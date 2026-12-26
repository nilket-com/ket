#![allow(dead_code, unused_imports)]

pub(crate) use std::path::{Path, PathBuf};
pub(crate) use std::sync::{Arc, Mutex};

pub(crate) use arrow::array::{Int32Array, Int64Array};
pub(crate) use arrow::datatypes::{DataType, Field, Schema};
pub(crate) use arrow::record_batch::RecordBatch;
pub(crate) use toron::binder::{PlannerConfig, bind};
pub(crate) use toron::catalog::MockCatalog;
pub(crate) use toron::distributed::identity::WorkerId;
pub(crate) use toron::error::{BindingError, StorageError};
pub(crate) use toron::exec::Executor;
pub(crate) use toron::ir::{CreateTableRowIdentity, Expr, LogicalPlan, ScalarValue, TableId};
pub(crate) use toron::network::tls::{
	DEFAULT_CLUSTER_DOMAIN, ListenerRole, PeerKind, admit_san, canonical_client_dns_name,
	canonical_daemon_dns_name, canonical_monitor_dns_name,
};
pub(crate) use toron::storage::{ScanRequest, ScanStream, StorageScan, TenantId};
pub(crate) use wendelon::schema::{
	LocalityPolicy, PrimaryKeyDescriptor, RowIdentityPolicy, SchemaEvolutionPolicy, TableObjectId,
	TableSchemaDescriptor,
};

pub(crate) fn enum_variant_count(enum_body: &str) -> usize {
	enum_body
		.lines()
		.filter(|line| {
			let trimmed = line.trim_start();
			trimmed
				.chars()
				.next()
				.is_some_and(|first| first.is_ascii_uppercase())
				&& (trimmed.ends_with(',') || trimmed.ends_with('{'))
		})
		.count()
}

pub(crate) fn derive_items_before(source: &str, marker: &str) -> Vec<String> {
	let before = source
		.split(marker)
		.next()
		.unwrap_or_else(|| panic!("missing marker {marker}"));
	let derives = before.rsplit("#[derive").next().unwrap_or("");
	derives
		.split(')')
		.next()
		.and_then(|line| line.split('(').nth(1))
		.unwrap_or("")
		.split(',')
		.map(str::trim)
		.filter(|item| !item.is_empty())
		.map(ToOwned::to_owned)
		.collect()
}

pub(crate) struct RecordingStorageScan {
	pub(crate) batch: RecordBatch,
	pub(crate) observations: Arc<Mutex<Vec<bool>>>,
}

#[async_trait::async_trait]
impl StorageScan for RecordingStorageScan {
	async fn scan(&self, request: ScanRequest) -> Result<ScanStream, StorageError> {
		self.observations
			.lock()
			.unwrap()
			.push(request.pbc_predicate.is_some());
		Ok(ScanStream::from_batches(
			self.batch.schema(),
			request.session_id,
			request.query_id,
			toron::storage::ScanOrigin::BaseRelation,
			vec![self.batch.clone()],
		))
	}
}

pub(crate) fn wendelon_catalog_method_body(source: &str, method: &str) -> String {
	let impl_block = source
		.split("impl Catalog for WendelonCatalog")
		.nth(1)
		.expect("WendelonCatalog Catalog impl");
	brace_blocks_after_marker(impl_block, method)
		.into_iter()
		.next()
		.unwrap_or_else(|| panic!("{method} body"))
		.1
}

pub(crate) fn source_lines(root: &Path) -> Vec<(PathBuf, usize, String)> {
	let files = source_files(root);
	files
		.into_iter()
		.flat_map(|file| {
			std::fs::read_to_string(&file)
				.expect("read source")
				.lines()
				.enumerate()
				.map(|(idx, line)| (file.clone(), idx + 1, line.to_string()))
				.collect::<Vec<_>>()
		})
		.collect()
}

pub(crate) fn toron_source_lines_for_adr039_negative_guards() -> Vec<(PathBuf, usize, String)> {
	let manifest_dir = manifest_dir();
	let architecture_test = manifest_dir.join("tests/architecture_test.rs");
	let architecture_dir = manifest_dir.join("tests/architecture");
	let mut lines = toron_source_lines("src");
	lines.extend(
		source_lines(&manifest_dir.join("tests"))
			.into_iter()
			.filter(|(path, _, _)| {
				path != &architecture_test && !path.starts_with(&architecture_dir)
			}),
	);
	lines
}

fn is_identifier_char(ch: char) -> bool {
	ch.is_ascii_alphanumeric() || ch == '_'
}

/// True when `symbol` occurs in `line` as the start of an identifier: the
/// character before the match must not be `[A-Za-z0-9_]`, and the character
/// after it must not be alphanumeric. A `_` or `-` continuation still hits, so
/// `tonic` catches its crate family (`tonic_build`, `tonic-web`) and `prost`
/// catches `prost_types`, while `monotonic` and `tonically` do not. Checks are
/// applied only at symbol ends that are identifier characters, so a symbol such
/// as `.unwrap(` keeps its plain substring meaning at the punctuation end. Every
/// start position is tried, so overlapping candidates are not skipped.
pub(crate) fn line_contains_identifier(line: &str, symbol: &str) -> bool {
	if symbol.is_empty() {
		return false;
	}
	let check_before = symbol.chars().next().is_some_and(is_identifier_char);
	let check_after = symbol.chars().next_back().is_some_and(is_identifier_char);
	line.char_indices().any(|(start, _)| {
		if !line[start..].starts_with(symbol) {
			return false;
		}
		let before_ok = !check_before
			|| !line[..start]
				.chars()
				.next_back()
				.is_some_and(is_identifier_char);
		let after_ok = !check_after
			|| !line[start + symbol.len()..]
				.chars()
				.next()
				.is_some_and(|ch| ch.is_ascii_alphanumeric());
		before_ok && after_ok
	})
}

#[test]
fn identifier_guard_hits_whole_identifiers() {
	for line in [
		"use tonic::",
		"tonic::transport",
		"x = tonic::transport::Server",
		"tonic",
		"tonic = \"0.12\"",
		"tonic.workspace = true",
		"[dependencies.tonic]",
		"use arrow-flight;",
		"use arrow_flight::x;",
		"use tonic_build::configure;",
		"tonic-web = \"0.12\"",
		"tonic_health::server",
	] {
		let symbol = if line.contains("arrow-flight") {
			"arrow-flight"
		} else if line.contains("arrow_flight") {
			"arrow_flight"
		} else {
			"tonic"
		};
		assert!(line_contains_identifier(line, symbol), "{line}");
	}
}

#[test]
fn identifier_guard_skips_embedded_names() {
	for line in [
		"monotonic",
		"fn is_monotonic() {}",
		"try_push_monotonic_signed_range(x)",
		"nonmonotonic",
		"tonically",
		"mytonic_x",
	] {
		assert!(!line_contains_identifier(line, "tonic"), "{line}");
	}
	assert!(!line_contains_identifier(
		"my_arrow_flight_x",
		"arrow_flight"
	));
	// Crate-family members still hit.
	assert!(line_contains_identifier("use prost_types::Any;", "prost"));
	assert!(line_contains_identifier(
		"arrow_flight_sql::x",
		"arrow_flight"
	));
	assert!(line_contains_identifier("x.unwrap()", ".unwrap("));
}

#[test]
fn substring_guard_still_hits_embedded_fragments() {
	for line in [
		"fn hot_reload_cert() {}",
		"reload_cert_chain(x)",
		"reload_cert",
	] {
		assert!(line_contains_substring(line, "reload_cert"), "{line}");
	}
	assert!(!line_contains_identifier(
		"fn hot_reload_cert() {}",
		"reload_cert"
	));
	assert!(line_contains_substring("FullTableUpdate", "FullTable"));
	assert!(!line_contains_substring("full_table", "FullTable"));
}

/// Plain substring match: a forbidden fragment hits anywhere in the line, so
/// `reload_cert` also catches `hot_reload_cert` and `reload_cert_chain`.
pub(crate) fn line_contains_substring(line: &str, symbol: &str) -> bool {
	line.contains(symbol)
}

/// Forbids each fragment anywhere in a Toron source line (substring match).
pub(crate) fn assert_toron_sources_do_not_contain(forbidden: &[&str]) {
	assert_toron_sources_do_not_match(forbidden, line_contains_substring);
}

/// Forbids each symbol only as a whole identifier (see `line_contains_identifier`).
pub(crate) fn assert_toron_sources_do_not_contain_identifiers(forbidden: &[&str]) {
	assert_toron_sources_do_not_match(forbidden, line_contains_identifier);
}

fn assert_toron_sources_do_not_match(forbidden: &[&str], matches: fn(&str, &str) -> bool) {
	let manifest_dir = manifest_dir();
	let offenders = toron_source_lines_for_adr039_negative_guards()
		.into_iter()
		.filter(|(_, _, line)| forbidden.iter().any(|symbol| matches(line, symbol)))
		.collect::<Vec<_>>();

	assert!(
		offenders.is_empty(),
		"Toron source contains forbidden symbol(s):\n{}",
		format_offenders(&manifest_dir, &offenders)
	);
}

pub(crate) fn assert_bounded_resource_tenant_labels_only(observability: &str) {
	for metric in [
		"tenant_memory_bytes_used",
		"tenant_memory_bytes_limit",
		"tenant_concurrency_active",
		"tenant_concurrency_limit",
		"tenant_admission_rejections_total",
	] {
		assert!(
			observability.contains(metric),
			"resource metric {metric} missing from observability source"
		);
	}
	for general_metric in [
		"listener_up",
		"listener_accepts_total",
		"listener_rejects_total",
		"metrics_scrapes_total",
		"daemon_ready",
		"daemon_uptime_seconds",
		"descriptors_loaded",
		"static_workers_configured",
	] {
		let offenders = observability
			.lines()
			.filter(|line| line.contains(general_metric) && line.contains("tenant_id"))
			.collect::<Vec<_>>();
		assert!(
			offenders.is_empty(),
			"general metric {general_metric} gained a tenant_id label: {offenders:?}"
		);
	}
	assert!(observability.contains("tenant_id=\\\"{label}\\\""));
	assert!(observability.contains("\"other\""));
	assert!(observability.contains("configured_tenant_ids"));
}

/// ADR 0751 split distributed/task.rs: its telemetry half moved to task_telemetry.rs. A test
/// that read task.rs reads both halves, in the parent's order, so no assertion's surface shrinks.
pub(crate) fn task_source_with_telemetry() -> String {
	let read =
		|rel: &str| std::fs::read_to_string(toron_crate_path(rel)).expect("read task source");
	read("src/distributed/task_telemetry.rs") + "\n" + &read("src/distributed/task.rs")
}

/// ADR 0751 moved the generic downstream registry from distributed/cancellation.rs to
/// downstream_cancellation.rs. A test that read cancellation.rs for it reads both, in that order.
pub(crate) fn cancellation_source_with_downstream() -> String {
	let read =
		|rel: &str| std::fs::read_to_string(toron_crate_path(rel)).expect("read cancellation");
	read("src/distributed/cancellation.rs")
		+ "\n"
		+ &read("src/distributed/downstream_cancellation.rs")
}

pub(crate) fn source_files(root: &Path) -> Vec<PathBuf> {
	let mut files = Vec::new();
	collect_rs_files(root, &mut files);
	// ADR 0749: a scan of Wendelon source that lost items to nilket-primitives also
	// scans the place they went. The path keeps `root` as its prefix.
	for moved in wendelon_moved_to_primitives_from(root, WENDELON_DIRS_MOVED_TO_PRIMITIVES) {
		if moved.is_dir() {
			collect_rs_files(&moved, &mut files);
		} else {
			files.push(moved);
		}
	}
	files.sort();
	files
}

/// ADR 0749: Wendelon source files whose items moved to nilket-primitives, each
/// with the nilket-primitives file that received them.
pub(crate) const WENDELON_FILES_MOVED_TO_PRIMITIVES: &[(&str, &str)] = &[
	("src/hash/blake3.rs", "src/hash/blake3.rs"),
	(
		"src/hash/descriptor_fingerprint.rs",
		"src/hash/descriptor_fingerprint.rs",
	),
	("src/hash/identity.rs", "src/hash/identity.rs"),
	("src/integration/compute.rs", "src/integration/compute.rs"),
	("src/schema/aggregate.rs", "src/schema/aggregate.rs"),
	("src/schema/core.rs", "src/schema/core.rs"),
	(
		"src/schema/optimizer_facts.rs",
		"src/schema/optimizer_facts.rs",
	),
	("src/schema/pbc.rs", "src/schema/pbc.rs"),
	(
		"src/schema/runtime_filter.rs",
		"src/schema/runtime_filter.rs",
	),
	("src/schema/table.rs", "src/schema/table.rs"),
	("src/schema/units.rs", "src/schema/units.rs"),
	("src/storage/ipc.rs", "src/storage/ipc.rs"),
	("src/storage/sketch.rs", "src/storage/sketch.rs"),
	("src/storage/stats.rs", "src/storage/stats.rs"),
	("crates/wendelon-client/src/lib.rs", "src/client.rs"),
];

/// ADR 0749: Wendelon source directories whose scans also cover the
/// nilket-primitives path that received their items.
pub(crate) const WENDELON_DIRS_MOVED_TO_PRIMITIVES: &[(&str, &str)] = &[
	("src", "src"),
	("src/hash", "src/hash"),
	("src/integration", "src/integration"),
	("src/schema", "src/schema"),
	("src/storage", "src/storage"),
	("crates/wendelon-client/src", "src/client.rs"),
];

/// The nilket-primitives paths that received items from the Wendelon `path`,
/// spelled from `path` itself so that every prefix of `path` stays a prefix.
pub(crate) fn wendelon_moved_to_primitives_from(
	path: &Path,
	table: &[(&str, &str)],
) -> Vec<PathBuf> {
	let Ok(path_identity) = path.canonicalize() else {
		return Vec::new();
	};
	table
		.iter()
		.filter(|(wendelon_rel, _)| {
			wendelon_manifest_dir()
				.join(wendelon_rel)
				.canonicalize()
				.is_ok_and(|moved_from| moved_from == path_identity)
		})
		.map(|(wendelon_rel, primitives_rel)| {
			let mut moved = path.to_path_buf();
			for _ in Path::new(wendelon_rel).components() {
				moved.push("..");
			}
			moved.push("../nilket-primitives");
			moved.push(primitives_rel);
			moved
		})
		.collect()
}

/// ADR 0749: a Wendelon source file, by its path under the Wendelon crate,
/// followed by the nilket-primitives file that received its moved items; only
/// the latter once the whole file moved.
pub(crate) fn wendelon_source_with_moved_items(rel: &str) -> String {
	let (_, primitives_rel) = WENDELON_FILES_MOVED_TO_PRIMITIVES
		.iter()
		.find(|(wendelon_rel, _)| *wendelon_rel == rel)
		.unwrap_or_else(|| panic!("{rel}: not a file that moved items to nilket-primitives"));
	let wendelon_path = wendelon_manifest_dir().join(rel);
	let primitives_path = wendelon_manifest_dir()
		.join("../nilket-primitives")
		.join(primitives_rel);
	let mut source = if wendelon_path.exists() {
		std::fs::read_to_string(&wendelon_path)
			.unwrap_or_else(|err| panic!("{}: {err}", wendelon_path.display()))
	} else {
		String::new()
	};
	source.push('\n');
	source.push_str(
		&std::fs::read_to_string(&primitives_path)
			.unwrap_or_else(|err| panic!("{}: {err}", primitives_path.display())),
	);
	source
}

pub(crate) fn binder_root_source() -> String {
	std::fs::read_to_string(toron_src("src/binder.rs")).expect("read binder root source")
}

pub(crate) fn binder_source_files() -> Vec<PathBuf> {
	let module_root = toron_src("src/binder");
	let mut production = Vec::new();
	let mut tests = Vec::new();

	assert!(module_root.is_dir(), "{} is missing", module_root.display());
	for path in source_files(&module_root) {
		let is_test_file = path
			.strip_prefix(&module_root)
			.ok()
			.and_then(|relative| relative.components().next())
			.is_some_and(|component| component.as_os_str() == std::ffi::OsStr::new("tests"));
		if is_test_file || path.file_name() == Some(std::ffi::OsStr::new("tests.rs")) {
			tests.push(path);
		} else {
			production.push(path);
		}
	}

	production.sort();
	tests.sort();

	let mut files = vec![toron_src("src/binder.rs")];
	files.extend(production);
	files.extend(tests);
	files
}

pub(crate) fn binder_source() -> String {
	binder_source_files()
		.into_iter()
		.map(|path| std::fs::read_to_string(path).expect("read binder source"))
		.collect::<Vec<_>>()
		.join("\n")
}

pub(crate) fn exec_root_source() -> String {
	std::fs::read_to_string(toron_src("src/exec.rs")).expect("read exec root source")
}

pub(crate) fn exec_join_root_source() -> String {
	std::fs::read_to_string(toron_src("src/exec/join.rs")).expect("read exec join root source")
}

pub(crate) fn exec_source_files() -> Vec<PathBuf> {
	let module_root = toron_src("src/exec");
	assert!(module_root.is_dir(), "{} is missing", module_root.display());
	let mut files = vec![toron_src("src/exec.rs")];
	files.extend(source_files(&module_root));
	files
}

pub(crate) fn exec_source() -> String {
	exec_source_files()
		.into_iter()
		.map(|path| std::fs::read_to_string(path).expect("read exec source"))
		.collect::<Vec<_>>()
		.join("\n")
}

pub(crate) fn wendelon_storage_manager_source() -> String {
	let src = wendelon_manifest_dir().join("src/storage");
	let module_root = src.join("manager");
	let mut files = vec![src.join("manager.rs")];
	if module_root.exists() {
		files.extend(source_files(&module_root));
	}
	files
		.into_iter()
		.map(|path| std::fs::read_to_string(path).expect("read Wendelon storage manager source"))
		.collect::<Vec<_>>()
		.join("\n")
}

pub(crate) fn architecture_corpus_source() -> String {
	let architecture_dir = manifest_dir().join("tests/architecture");
	source_files(&architecture_dir)
		.into_iter()
		.map(|path| std::fs::read_to_string(path).expect("read architecture source"))
		.collect::<Vec<_>>()
		.join("\n")
}

pub(crate) fn collect_rs_files(dir: &Path, out: &mut Vec<PathBuf>) {
	for entry in std::fs::read_dir(dir).expect("read source dir") {
		let entry = entry.expect("read dir entry");
		let path = entry.path();
		if path.is_dir() {
			collect_rs_files(&path, out);
		} else if path.extension().and_then(|ext| ext.to_str()) == Some("rs") {
			out.push(path);
		}
	}
}

pub(crate) fn brace_blocks_after_marker(source: &str, marker: &str) -> Vec<(usize, String)> {
	let mut blocks = Vec::new();
	let mut search_start = 0usize;
	while let Some(offset) = source[search_start..].find(marker) {
		let start = search_start + offset;
		let line = source[..start].matches('\n').count() + 1;
		let mut depth = 0usize;
		let mut saw_open = false;
		let mut end = None;
		for (relative_idx, ch) in source[start..].char_indices() {
			match ch {
				'{' => {
					saw_open = true;
					depth += 1;
				}
				'}' if saw_open => {
					depth = depth.saturating_sub(1);
					if depth == 0 {
						end = Some(start + relative_idx + ch.len_utf8());
						break;
					}
				}
				_ => {}
			}
		}
		if let Some(end) = end {
			blocks.push((line, source[start..end].to_string()));
			search_start = end;
		} else {
			blocks.push((line, source[start..].to_string()));
			break;
		}
	}
	blocks
}

pub(crate) fn format_offenders(
	manifest_dir: &Path,
	offenders: &[(PathBuf, usize, String)],
) -> String {
	offenders
		.iter()
		.map(|(file, line, source)| {
			format!(
				"{}:{line}: {}",
				file.strip_prefix(manifest_dir)
					.map(|relative| relative.display().to_string())
					.unwrap_or_else(|_| toron_display(file)),
				source.trim()
			)
		})
		.collect::<Vec<_>>()
		.join("\n")
}

pub(crate) fn manifest_dir() -> PathBuf {
	PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// ADR 0748 S4's core files (ADR 0765's boundary): core_boundary.rs classifies by them, and the Toron source resolver
/// below takes each logical path's default owner from them (ADR 0768).
pub(crate) const CORE_DIRS: [&str; 4] = ["ir/", "binder/", "sql_planner/", "exec/"];
pub(crate) const CORE_FILES: [&str; 28] = [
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

/// ADR 0768 (ADR 0748 S4-A-III): the crate that holds a file of Toron's source tree. A file is identified by its owner
/// and its logical path ("src/..."), never by the path alone: after S4-B six names exist in both crates.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Owner {
	Core,
	Toron,
}

/// ADR 0768: the crate directory of `owner`. Until S4-B both owners are this crate. S4-B switches this body.
fn owner_dir(owner: Owner) -> PathBuf {
	match owner {
		Owner::Core => manifest_dir().parent().expect("crates").join("toron-core"),
		Owner::Toron => manifest_dir(),
	}
}

/// ADR 0768: the physical source roots, in walk order. Each must exist: every resolver function calls this first,
/// so a missing root always fails. S4-B switches this body to toron-core's root, then this crate's.
pub(crate) fn toron_src_roots() -> Vec<PathBuf> {
	let roots = vec![
		owner_dir(Owner::Core).join("src"),
		owner_dir(Owner::Toron).join("src"),
	];
	for root in &roots {
		assert!(
			root.is_dir(),
			"Toron source root {} is missing",
			root.display()
		);
	}
	roots
}

/// ADR 0768: the part of a logical path under src/. The fixture mount is not a source file.
fn src_inner(rel: &str) -> &str {
	let inner = rel
		.strip_prefix("src/")
		.unwrap_or_else(|| panic!("{rel}: a logical Toron path starts with src/"));
	assert!(
		inner != "fixture_file.rs",
		"src/fixture_file.rs is a mount: read tests/support/fixture_file.rs"
	);
	inner
}

/// ADR 0768: whether a logical directory holds files of both owners (src/distributed).
fn is_mixed_dir(inner: &str) -> bool {
	let prefix = format!("{inner}/");
	!CORE_DIRS.contains(&prefix.as_str()) && CORE_FILES.iter().any(|file| file.starts_with(&prefix))
}

/// ADR 0768: the owner of a logical path that has one: Core for a core file or a path under a core directory, Toron
/// otherwise. A directory holding files of both owners has none.
pub(crate) fn toron_default_owner(rel: &str) -> Owner {
	let inner = src_inner(rel);
	assert!(
		!is_mixed_dir(inner),
		"{rel} holds core and Toron files: use toron_src_trees"
	);
	if CORE_FILES.contains(&inner)
		|| CORE_DIRS
			.iter()
			.any(|dir| inner.starts_with(dir) || format!("{inner}/") == *dir)
	{
		Owner::Core
	} else {
		Owner::Toron
	}
}

/// ADR 0769 (ADR 0748 S4-B): whether toron re-exports core's `module`::`name`: one of its `pub use toron_core::...;`
/// statements (lib.rs, distributed/mod.rs and the binder, catalog, error and storage shims) names `name`, globs
/// `module`, or re-exports `module` whole. A core item made `pub` for the adapter is not a toron path when false.
pub(crate) fn toron_reexports(module: &str, name: &str) -> bool {
	[
		"src/lib.rs",
		"src/distributed/mod.rs",
		"src/binder.rs",
		"src/catalog.rs",
		"src/error.rs",
		"src/storage.rs",
	]
	.iter()
	.flat_map(|rel| {
		let text = std::fs::read_to_string(toron_src_owned(Owner::Toron, rel))
			.expect("read a toron re-export file");
		text.match_indices("pub use toron_core::")
			.map(|(at, _)| {
				let end = at + text[at..].find(';').expect("a re-export ends");
				text[at..end].split_whitespace().collect::<String>()
			})
			.collect::<Vec<_>>()
	})
	.any(|statement| {
		let tokens = statement
			.split(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_'))
			.collect::<Vec<_>>();
		tokens.contains(&name)
			|| statement.contains(&format!("::{module}::*"))
			|| statement.match_indices(module).any(|(at, _)| {
				let before = statement[..at].chars().last();
				let after = statement[at + module.len()..].chars().next();
				matches!(before, Some(':' | '{' | ',')) && matches!(after, None | Some(',' | '}'))
			})
	})
}

/// ADR 0768: a logical path's file (or single-owner directory) under its default owner.
pub(crate) fn toron_src(rel: &str) -> PathBuf {
	toron_src_owned(toron_default_owner(rel), rel)
}

/// ADR 0768: a path relative to this crate, read by a helper that takes any of them: a logical "src/..." path through
/// toron_src, anything else (tests/..., ../toron-client/...) relative to this crate, which keeps it after S4-B.
pub(crate) fn toron_crate_path(rel: &str) -> PathBuf {
	if rel.starts_with("src/") {
		toron_src(rel)
	} else {
		manifest_dir().join(rel)
	}
}

/// ADR 0768: a logical path's file under `owner`; for the names that exist in both crates after S4-B. The file must
/// exist there: a missing expected owner fails even if the other root has a copy.
pub(crate) fn toron_src_owned(owner: Owner, rel: &str) -> PathBuf {
	toron_src_roots();
	src_inner(rel);
	let path = owner_dir(owner).join(rel);
	assert!(
		path.exists(),
		"{rel} is missing from its owner {owner:?} ({})",
		path.display()
	);
	path
}

/// ADR 0768: every root's copy of a logical file or directory ("src" is the whole tree), in root order, never merged
/// by relative path. At least one must exist.
pub(crate) fn toron_src_trees(rel: &str) -> Vec<PathBuf> {
	let roots = toron_src_roots();
	let inner = if rel == "src" { "" } else { src_inner(rel) };
	let trees: Vec<PathBuf> = roots
		.iter()
		.map(|root| {
			if inner.is_empty() {
				root.clone()
			} else {
				root.join(inner)
			}
		})
		.filter(|path| path.exists())
		.collect();
	assert!(!trees.is_empty(), "{rel} is in no Toron source root");
	trees
}

/// ADR 0768: an ordered list of paths: a logical directory expands to every root's copy, a logical file is its default
/// owner's, and an entry outside src/ stays relative to this crate.
pub(crate) fn toron_src_paths(entries: &[&str]) -> Vec<PathBuf> {
	let mut paths = Vec::new();
	for entry in entries {
		if !(*entry == "src" || entry.starts_with("src/")) {
			paths.push(manifest_dir().join(entry));
		} else if toron_src_trees(entry).iter().any(|path| path.is_dir()) {
			paths.extend(toron_src_trees(entry));
		} else {
			paths.push(toron_src(entry));
		}
	}
	paths
}

/// ADR 0768: no root holds the logical path.
pub(crate) fn toron_src_absent(rel: &str) -> bool {
	let inner = src_inner(rel);
	toron_src_roots()
		.iter()
		.all(|root| !root.join(inner).exists())
}

/// ADR 0768: the identity of a physical path under a source root: its owner and logical path. S4-B switches this body.
pub(crate) fn toron_owner(path: &Path) -> (Owner, PathBuf) {
	toron_src_roots();
	for owner in [Owner::Core, Owner::Toron] {
		if let Ok(rel) = path.strip_prefix(owner_dir(owner).join("src")) {
			return (owner, Path::new("src").join(rel));
		}
	}
	panic!("{} is under no Toron source root", path.display())
}

/// ADR 0768: whether a physical path is the file a logical path names under its default owner: an exemption by
/// identity, which cannot reach a same-named file of the other owner.
pub(crate) fn toron_is(path: &Path, rel: &str) -> bool {
	toron_owner(path) == (toron_default_owner(rel), PathBuf::from(rel))
}

/// ADR 0768: whether a physical path is under the logical directory `dir` of its default owner (an exemption by
/// identity for a whole directory).
pub(crate) fn toron_is_under(path: &Path, dir: &str) -> bool {
	let (owner, rel) = toron_owner(path);
	owner == toron_default_owner(dir) && rel.starts_with(dir)
}

/// ADR 0768: a path for a message: relative to its crate when it is under one, else whole. Never panics. S4-B
/// switches this body to strip either crate.
pub(crate) fn toron_display(path: &Path) -> String {
	[Owner::Core, Owner::Toron]
		.into_iter()
		.find_map(|owner| path.strip_prefix(owner_dir(owner)).ok())
		.unwrap_or(path)
		.display()
		.to_string()
}

/// ADR 0768: source_lines over every root's copy of a logical directory.
pub(crate) fn toron_source_lines(rel: &str) -> Vec<(PathBuf, usize, String)> {
	toron_src_trees(rel)
		.iter()
		.flat_map(|tree| source_lines(tree))
		.collect()
}

/// ADR 0768: source_files over every root's copy of a logical directory.
pub(crate) fn toron_source_files(rel: &str) -> Vec<PathBuf> {
	toron_src_trees(rel)
		.iter()
		.flat_map(|tree| source_files(tree))
		.collect()
}

pub(crate) fn wendelon_manifest_dir() -> PathBuf {
	manifest_dir()
		.parent()
		.expect("crates directory")
		.join("wendelon")
}

pub(crate) fn workspace_root_dir() -> PathBuf {
	manifest_dir()
		.parent()
		.expect("crates directory")
		.parent()
		.expect("workspace root")
		.to_path_buf()
}

pub(crate) fn tls_pki_source_text() -> String {
	let src_dir = workspace_root_dir().join("crates/tls-pki/src");
	source_files(&src_dir)
		.into_iter()
		.map(|path| std::fs::read_to_string(path).expect("read tls-pki source"))
		.collect::<Vec<_>>()
		.join("\n")
}

pub(crate) fn observability_http_source_text() -> String {
	let src_dir = workspace_root_dir().join("crates/observability/src/http");
	source_files(&src_dir)
		.into_iter()
		.map(|path| std::fs::read_to_string(path).expect("read observability::http source"))
		.collect::<Vec<_>>()
		.join("\n")
}

pub(crate) fn observability_audit_source_text() -> String {
	let src_dir = workspace_root_dir().join("crates/observability/src/audit");
	source_files(&src_dir)
		.into_iter()
		.map(|path| std::fs::read_to_string(path).expect("read observability::audit source"))
		.collect::<Vec<_>>()
		.join("\n")
}

pub(crate) fn observability_telemetry_source_text() -> String {
	let src_dir = workspace_root_dir().join("crates/observability/src/telemetry");
	source_files(&src_dir)
		.into_iter()
		.map(|path| std::fs::read_to_string(path).expect("read observability::telemetry source"))
		.collect::<Vec<_>>()
		.join("\n")
}

pub(crate) fn observability_manifest() -> String {
	std::fs::read_to_string(workspace_root_dir().join("crates/observability/Cargo.toml"))
		.expect("read observability manifest")
}

pub(crate) fn workspace_cargo_tomls() -> Vec<PathBuf> {
	let workspace_root = workspace_root_dir();
	let mut manifests = Vec::new();
	for relative_root in ["crates", "crates/wendelon/crates"] {
		let root = workspace_root.join(relative_root);
		for entry in std::fs::read_dir(root).expect("read workspace crate dir") {
			let path = entry.expect("read dir entry").path();
			let cargo_toml = path.join("Cargo.toml");
			if cargo_toml.exists() {
				manifests.push(cargo_toml);
			}
		}
	}
	manifests
}

pub(crate) fn descriptor() -> TableSchemaDescriptor {
	let schema = Schema::new(vec![
		Field::new("id", DataType::Int64, false),
		Field::new("amount", DataType::Int32, true),
		Field::new("ts", DataType::Int64, true),
	]);
	TableSchemaDescriptor::new(
		TableObjectId::new([0xA2; 16]),
		1,
		"architecture",
		"sales",
		&schema,
		RowIdentityPolicy::PrimaryKey(PrimaryKeyDescriptor::single("id")),
		LocalityPolicy::default_table_spread(),
		SchemaEvolutionPolicy::AdditiveOnly,
	)
	.expect("descriptor")
}

pub(crate) fn batch() -> RecordBatch {
	let schema = Arc::new(Schema::new(vec![
		Field::new("id", DataType::Int64, false),
		Field::new("amount", DataType::Int32, true),
		Field::new("ts", DataType::Int64, true),
	]));
	RecordBatch::try_new(
		schema,
		vec![
			Arc::new(Int64Array::from(vec![1, 2, 3])),
			Arc::new(Int32Array::from(vec![Some(10), Some(150), Some(200)])),
			Arc::new(Int64Array::from(vec![1_000, 2_000, 3_000])),
		],
	)
	.expect("batch")
}

/// ADR 0754: Toron's storage module followed by the Wendelon storage adapter
/// split out of it, so a guard over storage's text sees both halves.
pub(crate) fn toron_storage_source() -> String {
	let mut source = toron_storage_file("src/storage.rs");
	source.push('\n');
	source.push_str(&toron_storage_file("src/wendelon_storage.rs"));
	source
}

/// ADR 0754: the production part of each storage file (its text before the
/// first `#[cfg(test)]`), concatenated in the same order.
pub(crate) fn toron_storage_production_source() -> String {
	let storage = toron_storage_file("src/storage.rs");
	let adapter = toron_storage_file("src/wendelon_storage.rs");
	let mut source = production_part(&storage).to_owned();
	source.push('\n');
	source.push_str(production_part(&adapter));
	source
}

fn toron_storage_file(rel: &str) -> String {
	let path = toron_crate_path(rel);
	std::fs::read_to_string(&path).unwrap_or_else(|err| panic!("{}: {err}", path.display()))
}

fn production_part(source: &str) -> &str {
	source.split("#[cfg(test)]").next().unwrap_or(source)
}

/// ADR 0754: an entry in a list of Toron source files to scan.
pub(crate) trait StorageSourceEntry: Sized {
	/// The Wendelon storage adapter's entry, when this entry is storage.rs.
	fn adapter_entry(&self) -> Option<Self>;
}

impl StorageSourceEntry for PathBuf {
	fn adapter_entry(&self) -> Option<Self> {
		(*self == toron_src("src/storage.rs")).then(|| toron_src("src/wendelon_storage.rs"))
	}
}

impl StorageSourceEntry for &'static str {
	fn adapter_entry(&self) -> Option<Self> {
		(*self == "src/storage.rs").then_some("src/wendelon_storage.rs")
	}
}

/// ADR 0754: the entries in order, with the Wendelon storage adapter inserted
/// after storage.rs, so a scan over storage.rs also covers the code split out
/// of it.
pub(crate) fn with_storage_adapter<E: StorageSourceEntry>(
	entries: impl IntoIterator<Item = E>,
) -> Vec<E> {
	let mut expanded = Vec::new();
	for entry in entries {
		let adapter = entry.adapter_entry();
		expanded.push(entry);
		expanded.extend(adapter);
	}
	expanded
}

/// ADR 0755/0756: Toron's catalog module followed by the two files split out of
/// it, the Wendelon catalog adapter and then the CTAS catalog capability, so a
/// guard over the catalog's text sees all of it.
pub(crate) fn toron_catalog_source() -> String {
	let mut source = toron_storage_file("src/catalog.rs");
	source.push('\n');
	source.push_str(&toron_storage_file("src/wendelon_catalog.rs"));
	source.push('\n');
	source.push_str(&toron_storage_file("src/ctas_catalog.rs"));
	source
}

/// ADR 0755: an entry in a list of Toron source files to scan.
pub(crate) trait CatalogSourceEntry: Sized {
	/// The entries of the files split out of catalog.rs, in order (ADR 0755's
	/// Wendelon catalog adapter, then ADR 0756's CTAS catalog capability), when
	/// this entry is catalog.rs; otherwise none.
	fn catalog_split_entries(&self) -> Vec<Self>;
}

impl CatalogSourceEntry for PathBuf {
	fn catalog_split_entries(&self) -> Vec<Self> {
		if *self != toron_src("src/catalog.rs") {
			return Vec::new();
		}
		vec![
			toron_src("src/wendelon_catalog.rs"),
			toron_src("src/ctas_catalog.rs"),
		]
	}
}

impl CatalogSourceEntry for &'static str {
	fn catalog_split_entries(&self) -> Vec<Self> {
		if *self != "src/catalog.rs" {
			return Vec::new();
		}
		vec!["src/wendelon_catalog.rs", "src/ctas_catalog.rs"]
	}
}

/// ADR 0755: the entries in order, with each Wendelon adapter inserted after
/// the core file it was split out of (storage.rs, catalog.rs), so a scan over
/// those files also covers the code split out of them. ADR 0756: catalog.rs is
/// followed by both files split out of it.
pub(crate) fn with_wendelon_adapters<E: StorageSourceEntry + CatalogSourceEntry>(
	entries: impl IntoIterator<Item = E>,
) -> Vec<E> {
	let mut expanded = Vec::new();
	for entry in with_storage_adapter(entries) {
		let split = entry.catalog_split_entries();
		expanded.push(entry);
		expanded.extend(split);
	}
	expanded
}
