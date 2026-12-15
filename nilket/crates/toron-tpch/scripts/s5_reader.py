#!/usr/bin/env python3
"""ADR 0770 (Track 2 R0, S5): the SF8 pair reader. Fail-closed; recomputes everything from files.

usage: s5_reader.py MODE --pins PINS.json --run RUN_DIR
  MODE gate       the manifest gate only (the runner calls it before the first child)
       cutoff     attempt 1 complete: print the cells to rerun, one per line
       final      the verdict over attempts 1 and 2 and the launch evidence
       rehearsal  warmups only (two children per cell, attempt 1), digests and identities
  (negative controls: python3 -I -B s5_selftest.py s5_reader.py)

PINS.json (sealed in the packet) names, relative to its own directory or absolute:
  board, board_sha256, digests (cell<TAB>digest, 22 lines), digests_sha256,
  lock_diff, lock_diff_sha256, control/treatment: {manifest, manifest_sha256, tree, lock_sha256},
  cells, coordinate (affinity, fingerprint, data_source).

Exit codes: 0 PASS/ok, 1 FAIL, 2 usage, 3 INVALID, 4 WITHHELD.
Precedence in final (ADR 0770): FAIL by threshold 3 (a digest mismatch anywhere) > INVALID > WITHHELD >
FAIL by threshold 1 or 2 on admissible timings > PASS.
"""
import hashlib
import json
import math
import os
import statistics
import struct
import sys
from pathlib import Path

PAIRS = 5
CUTOFF = 0.04
MEM = 2147483648
PASS, FAIL, USAGE, INVALID, WITHHELD = 0, 1, 2, 3, 4
JOURNAL_ENTRY_CAP = 20000
JOURNAL_BYTE_CAP = 64 * 1024 * 1024
SCHEDULE_FIELDS = ["token", "attempt", "cell", "phase", "arm", "pair", "position", "run_index",
                   "warmup", "manifest", "exe_sha256", "rc", "start_ms", "end_ms", "row_file"]


class Invalid(Exception):
    pass


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


# ---- evidence.rs canonical encoding (BuildManifest v1|2, BuildRecipe v1) ----------------------

class Cursor:
    def __init__(self, data):
        self.data, self.pos = data, 0

    def byte(self):
        if self.pos >= len(self.data):
            raise Invalid("truncated manifest")
        b = self.data[self.pos]
        self.pos += 1
        return b

    def u32(self):
        if self.pos + 4 > len(self.data):
            raise Invalid("truncated manifest length")
        (v,) = struct.unpack(">I", self.data[self.pos:self.pos + 4])
        self.pos += 4
        return v

    def bytes_(self):
        n = self.u32()
        if self.pos + n > len(self.data):
            raise Invalid("truncated manifest field")
        v = self.data[self.pos:self.pos + n]
        self.pos += n
        return v

    def string(self):
        try:
            return self.bytes_().decode("utf-8")
        except UnicodeDecodeError:
            raise Invalid("manifest field is not UTF-8")

    def strings(self):
        n = self.u32()
        if n > 65536:
            raise Invalid("manifest list over bound")
        return [self.string() for _ in range(n)]

    def finish(self, what):
        if self.pos != len(self.data):
            raise Invalid(f"trailing bytes after {what}")


def is_sha(s):
    return isinstance(s, str) and len(s) == 64 and all(c in "0123456789abcdef" for c in s)


def decode_manifest(data):
    c = Cursor(data)
    version = c.byte()
    if version not in (1, 2):
        raise Invalid(f"unknown build manifest version {version}")
    m = {"source_tree_id": c.string(), "commit_hint": c.string()}
    recipe_bytes = c.bytes_()
    rc = Cursor(recipe_bytes)
    if rc.byte() != 1:
        raise Invalid("unknown recipe version")
    m["recipe"] = {"profile": rc.string(), "features": rc.strings(), "target": rc.string(),
                   "rustc_version": rc.string(), "rustflags_sha256": rc.string(),
                   "cargo_lock_sha256": rc.string()}
    rc.finish("recipe")
    m["recipe_bytes_sha256"] = hashlib.sha256(recipe_bytes).hexdigest()
    m["recipe_digest"] = c.string()
    m["harness"] = {"sha256": c.string(), "staged_path": c.string()}
    m["toron"] = {"sha256": c.string(), "staged_path": c.string()}
    m["duckdb"] = None
    if version >= 2:
        tag = c.byte()
        if tag == 1:
            m["duckdb"] = {"sha256": c.string(), "staged_path": c.string()}
        elif tag != 0:
            raise Invalid("invalid optional executable tag")
    m["untracked_build_inputs"] = c.strings()
    c.finish("build manifest")
    for f in (m["harness"]["sha256"], m["toron"]["sha256"], m["recipe"]["rustflags_sha256"],
              m["recipe"]["cargo_lock_sha256"]):
        if not is_sha(f):
            raise Invalid("manifest carries a malformed sha256")
    return m


def encode_manifest(m):  # used by selftest only
    def s(b, v):
        v = v.encode()
        b += struct.pack(">I", len(v)) + v

    def ss(b, vs):
        b += struct.pack(">I", len(vs))
        for v in vs:
            s(b, v)
    r = bytearray([1])
    rec = m["recipe"]
    s(r, rec["profile"]); ss(r, rec["features"]); s(r, rec["target"]); s(r, rec["rustc_version"])
    s(r, rec["rustflags_sha256"]); s(r, rec["cargo_lock_sha256"])
    b = bytearray([2])
    s(b, m["source_tree_id"]); s(b, m["commit_hint"])
    b += struct.pack(">I", len(r)) + r
    s(b, m.get("recipe_digest") or hashlib.sha256(bytes(r)).hexdigest())
    for k in ("harness", "toron"):
        s(b, m[k]["sha256"]); s(b, m[k]["staged_path"])
    b += bytes([0])
    ss(b, m["untracked_build_inputs"])
    return bytes(b)


# ---- pins and frozen inputs -------------------------------------------------------------------

def load_pins(path):
    path = Path(path)
    pins = json.loads(path.read_text())
    base = path.parent

    def resolve(p):
        p = Path(p)
        return p if p.is_absolute() else base / p
    for key in ("board", "digests", "lock_diff"):
        f = resolve(pins[key])
        if sha256_file(f) != pins[key + "_sha256"]:
            raise Invalid(f"{key} {f} does not match its pinned sha256")
        pins[key + "_path"] = f
    for arm in ("control", "treatment"):
        f = resolve(pins[arm]["manifest"])
        if sha256_file(f) != pins[arm]["manifest_sha256"]:
            raise Invalid(f"{arm} manifest {f} does not match its pinned sha256")
        pins[arm]["manifest_path"] = f
    return pins


def load_board(pins):
    header, cells = None, {}
    for line in pins["board_path"].read_text().splitlines():
        if not line.strip():
            continue
        row = json.loads(line)
        if row.get("kind") == "artifact_header":
            if header is not None:
                raise Invalid("board has two headers")
            header = row
        elif row.get("kind") == "cell_summary" and row.get("engine") == "toron":
            if row["query"] in cells:
                raise Invalid(f"board has two toron summaries for {row['query']}")
            if row.get("status") != "pass" or not isinstance(row.get("digest"), str):
                raise Invalid(f"board toron {row['query']} is not a passing cell with a digest")
            cells[row["query"]] = row
    if header is None:
        raise Invalid("board has no header")
    want = {"candidate_authority": True, "mode": "strict", "scale_factor": 8.0, "memory_per_task": MEM,
            "spill_bytes_reserved": MEM, "partition_work_concurrency_requested": 1,
            "dataset_verification": "full_hash", "cpu_affinity_requested_provenance": "explicit",
            "cpu_affinity_requested": pins["coordinate"]["board_affinity"],
            "dataset_manifest_fingerprint": pins["coordinate"]["fingerprint"],
            "data_source": pins["coordinate"]["data_source"]}
    for f, v in want.items():
        if header.get(f) != v:
            raise Invalid(f"board header {f} is {header.get(f)!r}, expected {v!r}")
    digests = {}
    for line in pins["digests_path"].read_text().splitlines():
        cell, digest = line.split("\t")
        digests[cell] = digest
    if sorted(digests) != sorted(pins["cells"]) or sorted(cells) != sorted(pins["cells"]):
        raise Invalid("digest extract, board and pinned cells disagree")
    for cell, d in digests.items():
        if cells[cell]["digest"] != d:
            raise Invalid(f"digest extract for {cell} is not the board's")
    return header, digests


# ---- the manifest gate (adr588_manifest_gate + Adr588Arm::load, the lock clause declared) -------

def manifest_gate(pins, rehash=True):
    arms = {}
    for arm in ("control", "treatment"):
        m = decode_manifest(pins[arm]["manifest_path"].read_bytes())
        if m["recipe_digest"] != m["recipe_bytes_sha256"]:
            raise Invalid(f"{arm} recipe digest is not the sha256 of its recipe")
        if m["recipe"]["profile"] != "release":
            raise Invalid(f"{arm} recipe profile {m['recipe']['profile']!r}")
        if m["recipe"]["cargo_lock_sha256"] != pins[arm]["lock_sha256"]:
            raise Invalid(f"{arm} lock hash is not the pinned one")
        if m["source_tree_id"] != pins[arm]["tree"]:
            raise Invalid(f"{arm} source tree {m['source_tree_id']} is not the pinned tree")
        if m["harness"]["sha256"] != m["toron"]["sha256"]:
            raise Invalid(f"{arm} manifest stages a harness different from its toron executable")
        if m["untracked_build_inputs"]:
            raise Invalid(f"{arm} has untracked build inputs")
        if rehash:
            exe = Path(m["toron"]["staged_path"])
            if not exe.is_file() or sha256_file(exe) != m["toron"]["sha256"]:
                raise Invalid(f"{arm} staged executable does not re-hash to its manifest")
        arms[arm] = m
    c, t = arms["control"]["recipe"], arms["treatment"]["recipe"]
    for f in ("profile", "features", "target", "rustc_version", "rustflags_sha256"):
        if c[f] != t[f]:
            raise Invalid(f"recipes differ in {f}, which the amendment does not allow")
    if arms["control"]["source_tree_id"] == arms["treatment"]["source_tree_id"]:
        raise Invalid("control and treatment are the same source tree")
    if arms["control"]["toron"]["sha256"] == arms["treatment"]["toron"]["sha256"]:
        raise Invalid("control and treatment are the same executable")
    check_lock_diff(pins["lock_diff_path"].read_text())
    return arms


def check_lock_diff(text):
    added_names = []
    for line in text.splitlines():
        if line.startswith(("+++", "---")):
            continue
        if line.startswith("-"):
            raise Invalid("the lock diff removes a line")
        if line.startswith("+"):
            body = line[1:].strip()
            if body.startswith(("source =", "checksum =")):
                raise Invalid(f"the lock diff adds {body.split('=')[0].strip()} line")
            if body.startswith("name ="):
                added_names.append(body.split("=", 1)[1].strip().strip('"'))
    if sorted(added_names) != ["nilket-primitives", "toron-core", "toron-core-host-check", "toron-query-id"]:
        raise Invalid(f"the lock diff adds packages {added_names}")


# ---- schedule and rows -------------------------------------------------------------------------

def read_schedule(run):
    out = []
    for n, line in enumerate((run / "schedule.tsv").read_text().splitlines(), 1):
        parts = line.split("\t")
        if len(parts) != len(SCHEDULE_FIELDS):
            raise Invalid(f"schedule.tsv line {n} has {len(parts)} fields")
        e = dict(zip(SCHEDULE_FIELDS, parts))
        for k in ("attempt", "run_index", "rc", "start_ms", "end_ms"):
            e[k] = int(e[k])
        for k in ("pair", "position"):
            e[k] = None if e[k] == "-" else int(e[k])
        if e["warmup"] not in ("true", "false"):
            raise Invalid(f"schedule.tsv line {n} warmup {e['warmup']!r}")
        e["warmup"] = e["warmup"] == "true"
        out.append(e)
    return out


def expected_sequence(full):
    seq = [("warmup", "control", None, None, 0, True), ("warmup", "treatment", None, None, 0, True)]
    if full:
        for p in range(PAIRS):
            order = ("control", "treatment") if p % 2 == 0 else ("treatment", "control")
            for pos, arm in enumerate(order):
                seq.append(("pair", arm, p, pos, p, False))
    return seq


def row_name(attempt, cell, idx, arm):
    return f"rows/a{attempt}-{cell}-{idx:02d}-{arm}.json"


def read_row(path):
    lines = [ln for ln in path.read_text().splitlines() if ln.strip()]
    if len(lines) != 1:
        raise Invalid(f"{path.name} has {len(lines)} rows")
    row = json.loads(lines[0])
    if not isinstance(row, dict):
        raise Invalid(f"{path.name} is not a JSON object")
    return row


def threshold3(run, digests):
    """Every row file the runner wrote, parsed for its digest before any validity decision."""
    mismatches, unreadable = [], []
    rows_dir = run / "rows"
    for path in sorted(rows_dir.iterdir()) if rows_dir.is_dir() else []:
        parts = path.name.split("-")
        cell = parts[1] if len(parts) == 4 else None
        try:
            row = read_row(path)
        except (Invalid, ValueError, UnicodeDecodeError) as err:
            unreadable.append(f"{path.name}: {err}")
            continue
        digest = row.get("digest")
        if cell not in digests:
            unreadable.append(f"{path.name}: unknown cell")
        elif digest is not None and digest != digests[cell]:
            mismatches.append({"file": path.name, "cell": cell, "digest": str(digest)[:80]})
    return mismatches, unreadable


def check_row(row, e, ident, pins):
    cell, arm = e["cell"], e["arm"]
    where = f"{cell} a{e['attempt']} {arm} {e['phase']} pair {e['pair']}"
    text = lambda f: row.get(f) if isinstance(row.get(f), str) else None
    if text("status") != "pass":
        raise Invalid(f"{where}: status {row.get('status')!r}")
    if text("query") != cell or text("engine") != "toron":
        raise Invalid(f"{where}: not a {cell} toron row")
    if (text("mode") != "strict" or row.get("scale_factor") != 8.0 or row.get("memory_per_task") != MEM
            or row.get("spill_bytes_reserved") != MEM or row.get("partition_work_concurrency_requested") != 1):
        raise Invalid(f"{where}: not at the coordinate")
    if row.get("diagnostics_disabled") is not True:
        raise Invalid(f"{where}: diagnostics_disabled {row.get('diagnostics_disabled')!r}")
    aff = pins["coordinate"]["affinity"]
    for f, want in (("cpu_affinity_requested", aff), ("cpu_affinity_requested_provenance", "explicit"),
                    ("cpu_affinity_observed", aff), ("dataset_verification", "full_hash"),
                    ("dataset_manifest_fingerprint", pins["coordinate"]["fingerprint"]),
                    ("data_source", pins["coordinate"]["data_source"])):
        if text(f) != want:
            raise Invalid(f"{where}: {f} is {text(f)!r}, expected {want!r}")
    ev = row.get("evidence_identity")
    if not isinstance(ev, dict):
        raise Invalid(f"{where}: no evidence_identity")
    for f, want in (("executable_sha256", ident["toron"]["sha256"]), ("source_tree_id", ident["source_tree_id"]),
                    ("recipe_sha256", ident["recipe_digest"])):
        if ev.get(f) != want:
            raise Invalid(f"{where}: evidence_identity.{f} is {ev.get(f)!r}")
    ri = row.get("run_index")
    if isinstance(ri, bool) or not isinstance(ri, int) or ri != e["run_index"]:
        raise Invalid(f"{where}: row run_index {ri!r}, scheduled {e['run_index']}")
    if not isinstance(row.get("warmup"), bool) or row["warmup"] != e["warmup"]:
        raise Invalid(f"{where}: row warmup {row.get('warmup')!r}, scheduled {e['warmup']}")
    ms = row.get("execute_ms")
    if isinstance(ms, bool) or not isinstance(ms, (int, float)) or not math.isfinite(ms) or ms <= 0:
        raise Invalid(f"{where}: execute_ms {ms!r}")
    if not isinstance(row.get("digest"), str):
        raise Invalid(f"{where}: no digest")
    return float(ms)


def evaluate_attempt(entries, cell, attempt, run, arms, pins, full, token):
    got = [(e["phase"], e["arm"], e["pair"], e["position"], e["run_index"], e["warmup"]) for e in entries]
    if got != expected_sequence(full):
        raise Invalid(f"{cell} attempt {attempt}: schedule order {got}")
    rows = []
    for idx, e in enumerate(entries):
        if e["token"] != token:
            raise Invalid(f"{cell} a{attempt}: attempt token {e['token']!r}")
        ident = arms[e["arm"]]
        if e["manifest"] != launched_manifest(pins, e["arm"]) or e["exe_sha256"] != ident["toron"]["sha256"]:
            raise Invalid(f"{cell} a{attempt} {e['arm']}: launched manifest or executable is not the arm's")
        if e["rc"] != 0:
            raise Invalid(f"{cell} a{attempt} {e['arm']} {e['phase']}: rc {e['rc']}")
        if e["row_file"] != row_name(attempt, cell, idx, e["arm"]):
            raise Invalid(f"{cell} a{attempt}: row file {e['row_file']!r}")
        ms = check_row(read_row(run / e["row_file"]), e, ident, pins)
        rows.append(dict(e, execute_ms=ms))
    res = {"rows": rows}
    if full:
        pairs = []
        for p in range(PAIRS):
            c = [r["execute_ms"] for r in rows if r["pair"] == p and r["arm"] == "control"]
            t = [r["execute_ms"] for r in rows if r["pair"] == p and r["arm"] == "treatment"]
            pairs.append((c[0], t[0]))
        controls = [c for c, _ in pairs]
        d = [t - c for c, t in pairs]
        rng = max(controls) - min(controls)
        med_c = statistics.median(controls)
        res.update(control_ms=controls, treatment_ms=[t for _, t in pairs], d_ms=d,
                   median_d_ms=statistics.median(d), median_control_ms=med_c, range_control_ms=rng,
                   over_cutoff=rng > CUTOFF * med_c,
                   threshold1=all(x > 0 for x in d) and statistics.median(d) > 2 * rng)
    return res


def launched_manifest(pins, arm):
    """The path the runner launched with: the approved packet directory on the host, not the local copy."""
    return pins["launch_dir"].rstrip("/") + "/" + pins[arm]["manifest"]


def expected_rehash(pins, arms):
    lines = {f"{arms[a]['toron']['sha256']}  {arms[a]['toron']['staged_path']}" for a in ("control", "treatment")}
    lines |= {f"{pins[a]['manifest_sha256']}  {launched_manifest(pins, a)}" for a in ("control", "treatment")}
    return lines


def check_cpus(run, name, pins):
    spec = pins["cpus"]
    lines = (run / name).read_text().splitlines()
    if len(lines) != spec["count"]:
        raise Invalid(f"{name} has {len(lines)} CPU records, the host has {spec['count']}")
    for n, line in enumerate(lines):
        parts = line.split("\t")
        if len(parts) != 4 or parts[0] != f"cpu{n}":
            raise Invalid(f"{name} line {n + 1} is not cpu{n}'s record: {line[:80]!r}")
        f = dict(x.split("=", 1) for x in parts[1:] if "=" in x)
        if parts[0] in spec["offline"]:
            if f.get("online") != "0":
                raise Invalid(f"{name}: {parts[0]} is online, the plan has it offline")
            continue
        if f.get("online") != "1" or not f.get("cpuinfo_max_freq", "").isdigit():
            raise Invalid(f"{name}: {parts[0]} record {line[:80]!r}")
        cap = min(spec["cap_khz"], int(f["cpuinfo_max_freq"]))
        if f.get("scaling_max_freq") != str(cap):
            raise Invalid(f"{name}: {parts[0]} scaling_max_freq {f.get('scaling_max_freq')!r}, the rule gives {cap}")


def check_host(run, pins, arms, end):
    """The host and the staged bytes as the plan fixes them: at the start always, at the end when the
    run is being judged (a cutoff read runs before the end records exist)."""
    want = expected_rehash(pins, arms)
    phases = [("start", "rehash-before.txt")] + ([("end", "rehash-after.txt")] if end else [])
    for phase, rehash in phases:
        got = (run / f"host-{phase}.txt").read_text().strip()
        if got != pins["host_state"]:
            raise Invalid(f"host-{phase}.txt reads {got!r}, the plan fixes {pins['host_state']!r}")
        check_cpus(run, f"host-{phase}-cpus.tsv", pins)
        lines = (run / rehash).read_text().splitlines()
        if len(lines) != 4 or set(lines) != want:
            raise Invalid(f"{rehash} is not the four pinned sha256/path pairs: {lines[:4]}")


def check_gates(run, keys):
    """Exactly one satisfying ADR 593 start-gate sample per cell-attempt (ADR 0770)."""
    seen = {}
    for n, line in enumerate((run / "gates.tsv").read_text().splitlines(), 1):
        parts = line.split("\t")
        if len(parts) != 5:
            raise Invalid(f"gates.tsv line {n} is not a passing sample: {line[:80]!r}")
        label, _ms, _waited, temp, load = parts
        if label in seen:
            raise Invalid(f"gates.tsv has two samples for {label}")
        if not (temp.lstrip("-").isdigit() and int(temp) <= 45000):
            raise Invalid(f"gates.tsv {label}: package temperature {temp!r}")
        try:
            if not float(load) < 0.3:
                raise Invalid(f"gates.tsv {label}: load {load}")
        except ValueError:
            raise Invalid(f"gates.tsv {label}: load {load!r}")
        seen[label] = True
    want = {f"a{attempt}-{cell}" for cell, attempt in keys}
    if set(seen) != want:
        raise Invalid(f"gate samples {sorted(set(seen) ^ want)[:5]} do not match the cell-attempts run")


def evaluate(pins, run, full, require_attempt2_consistency=True, end=True):
    arms = manifest_gate(pins, rehash=False)
    sched = read_schedule(run)
    token = (run / "token").read_text().strip()
    groups = {}
    for e in sched:
        groups.setdefault((e["cell"], e["attempt"]), []).append(e)
    listed = {e["row_file"] for e in sched}
    on_disk = {f"rows/{p.name}" for p in (run / "rows").iterdir()} if (run / "rows").is_dir() else set()
    if listed != on_disk or len(listed) != len(sched):
        raise Invalid(f"row files on disk and in the schedule differ: extra {sorted(on_disk - listed)[:5]}, "
                      f"missing {sorted(listed - on_disk)[:5]}")
    cells = pins["cells"]
    check_gates(run, set(groups))
    check_host(run, pins, arms, end)
    for (cell, attempt) in groups:
        if cell not in cells or attempt not in (1, 2) or (attempt == 2 and not full):
            raise Invalid(f"unexpected schedule group {cell} attempt {attempt}")
    if [e["cell"] for e in sched if e["attempt"] == 1][::len(expected_sequence(full))] != cells:
        raise Invalid("attempt 1 does not run the cells in order")
    report = {}
    for cell in cells:
        if (cell, 1) not in groups:
            raise Invalid(f"{cell}: no attempt 1")
        report[cell] = {"attempt1": evaluate_attempt(groups[(cell, 1)], cell, 1, run, arms, pins, full, token)}
    if full:
        rerun = [c for c in cells if report[c]["attempt1"]["over_cutoff"]]
        have2 = [c for c in cells if (c, 2) in groups]
        if require_attempt2_consistency and have2 != rerun:
            raise Invalid(f"attempt 2 ran {have2}, the recomputed rerun set is {rerun}")
        for cell in have2:
            report[cell]["attempt2"] = evaluate_attempt(groups[(cell, 2)], cell, 2, run, arms, pins, full, token)
    return report


# ---- launch separation (ADR 595, main.rs adr595_launch_verdicts) --------------------------------

def is_session_source(src, msg):
    return (src in ("ssh.service", "sshd.service", "sshd", "sshd-session", "systemd-logind.service")
            or (src.startswith("session-") and src.endswith(".scope"))
            or (src == "init.scope" and "session-" in msg))


def norm_boot(b):
    if not isinstance(b, str):
        return None
    t = b.strip()
    dashed = len(t) == 36 and all((c == "-") if i in (8, 13, 18, 23) else c in "0123456789abcdefABCDEF"
                                  for i, c in enumerate(t))
    plain = len(t) == 32 and all(c in "0123456789abcdefABCDEF" for c in t)
    return t.replace("-", "").lower() if (dashed or plain) else None


def launch_verdict(run, sched):
    launch = dict(line.split("=", 1) for line in (run / "launch.env").read_text().splitlines() if "=" in line)
    reasons = []
    try:
        launch_ms = float(launch["ADR595_LAUNCH_UNIX_MS"])
        delay_s = float(launch["ADR595_DELAY_SECONDS"])
        session = launch["ADR595_LAUNCHER_SESSION_ID"]
        boot = norm_boot(launch["ADR595_BOOT_ID"])
        start = dict(line.split("=", 1) for line in (run / "start.txt").read_text().splitlines() if "=" in line)
        trigger_ms = float(start["timer_last_trigger_unix_ms"])
        runner_ms = float(start["runner_start_unix_ms"])
        if norm_boot(start["boot_id"]) != boot or boot is None:
            reasons.append("the runner's boot is not the launcher's, or the boot id is malformed")
        if start.get("cgroup_in_session_scope") != "false":
            reasons.append("the runner runs inside a session scope")
        if trigger_ms - (launch_ms + delay_s * 1000.0) > 30000.0:
            reasons.append("the timer triggered late")
        if runner_ms - trigger_ms > 30000.0:
            reasons.append("the runner started late after the trigger")
    except (KeyError, ValueError, OSError) as err:
        return "unknown", [f"launch record incomplete: {err}"]
    first = min(e["start_ms"] for e in sched)
    last = max(e["end_ms"] for e in sched)
    jr = run / "journal"
    try:
        bounds = dict(line.split("=", 1) for line in (jr / "bounds").read_text().splitlines() if "=" in line)
        since, until = float(bounds["since_unix_ms"]), float(bounds["until_unix_ms"])
        collection_start = float(bounds["collection_start_unix_ms"])
        rc = (jr / "rc").read_text().strip()
        stderr = (jr / "stderr").read_bytes()
        raw = (jr / "journal.jsonl").read_bytes()
    except (KeyError, ValueError, OSError) as err:
        return "unknown", [f"journal collection incomplete: {err}"]
    state = "collected"
    if collection_start <= until:
        state = f"started at {collection_start}, not after its upper bound {until}"
    elif rc != "0" or stderr.strip():
        state = f"degraded (rc {rc}, stderr {len(stderr)} bytes)"
    if len(raw) > JOURNAL_BYTE_CAP:
        state = "truncated (byte cap)"
    entries, malformed = [], 0
    for line in raw.decode("utf-8", "replace").splitlines():
        if not line.strip():
            continue
        try:
            v = json.loads(line)
            ts = int(v["__REALTIME_TIMESTAMP"])
        except (ValueError, KeyError, TypeError):
            malformed += 1
            continue
        src = v.get("_SYSTEMD_UNIT") or v.get("SYSLOG_IDENTIFIER") or v.get("_COMM") or ""
        msg = v.get("MESSAGE")
        if isinstance(msg, list):
            msg = bytes(x for x in msg if isinstance(x, int)).decode("utf-8", "replace")
        entries.append((ts / 1000.0, src if isinstance(src, str) else "", msg if isinstance(msg, str) else "",
                        norm_boot(v.get("_BOOT_ID"))))
    if malformed:
        state = f"degraded ({malformed} malformed)"
    if len(entries) > JOURNAL_ENTRY_CAP:
        state = "truncated (entry cap)"
    sep_since, win_since, win_until = launch_ms - 1000.0, first - 1000.0, last + 1000.0
    if state != "collected" or not (since <= sep_since and until >= win_until):
        return "unknown", reasons + [f"journal {state}; covers [{since}, {until}] vs [{sep_since}, {win_until}]"]
    needle = f"Session {session} logged out"
    logouts = [t for t, src, msg, b in entries
               if needle in msg and src == "systemd-logind.service" and b is not None and b == boot]
    if not any(sep_since <= t < first for t in logouts):
        reasons.append(f"no logind '{needle}' on this boot in [launch-1s, first child)")
    events = [(t, src, msg[:120]) for t, src, msg, _ in entries if win_since <= t <= win_until and is_session_source(src, msg)]
    if events:
        reasons.append(f"{len(events)} session entries in the window, first {events[0]}")
    return ("verified" if not reasons else "failed"), reasons


# ---- modes -------------------------------------------------------------------------------------

def final(pins, run):
    digests = load_board(pins)[1]
    mismatches, unreadable = threshold3(run, digests)
    out = {"threshold3_mismatches": mismatches, "unreadable_rows": unreadable}
    status, invalid_reason, report = None, None, None
    try:
        manifest_gate(pins, rehash=False)
        report = evaluate(pins, run, full=True)
    except (Invalid, OSError, ValueError, KeyError, IndexError) as err:
        invalid_reason = f"{type(err).__name__}: {err}"
    t1, closed, t2 = [], [], False
    if report is not None:
        sum_d = sum_c = 0.0
        for cell, entry in report.items():
            t = entry.get("attempt2", entry["attempt1"])
            sum_d += t["median_d_ms"]
            sum_c += t["median_control_ms"]
            if "attempt2" in entry and t["over_cutoff"]:
                closed.append(cell)
            elif t["threshold1"]:
                t1.append(cell)
        t2 = sum_d > 0.01 * sum_c
        out.update(sum_median_d_ms=sum_d, sum_median_control_ms=sum_c, threshold2_bound_ms=0.01 * sum_c,
                   cells={c: {k: {kk: vv for kk, vv in v.items() if kk != "rows"} for k, v in e.items()}
                          for c, e in report.items()})
    out.update(threshold1_cells=t1, threshold2=t2, closed_on_variability=closed, invalid=invalid_reason)
    # Precedence (ADR 0770): threshold 3 > INVALID > WITHHELD > thresholds 1/2 on admissible timings > PASS.
    if mismatches:
        status, out["fail_by"] = "FAIL", "threshold 3"
    elif invalid_reason or unreadable:
        status = "INVALID"
    else:
        sched = read_schedule(run)
        lv, reasons = launch_verdict(run, sched)
        out["launch"] = {"verdict": lv, "reasons": reasons}
        if lv != "verified":
            status = "WITHHELD"
        elif t1 or t2:
            status, out["fail_by"] = "FAIL", "threshold 1" if t1 else "threshold 2"
        else:
            status = "PASS"
    out["verdict"] = status
    return out, {"PASS": PASS, "FAIL": FAIL, "INVALID": INVALID, "WITHHELD": WITHHELD}[status]


def main(argv):
    if len(argv) < 2:
        print(__doc__, file=sys.stderr)
        return USAGE
    mode = argv[1]
    args = dict(zip(argv[2::2], argv[3::2]))
    if "--pins" not in args or "--run" not in args:
        print(__doc__, file=sys.stderr)
        return USAGE
    run = Path(args["--run"])
    try:
        pins = load_pins(args["--pins"])
        if mode == "gate":
            arms = manifest_gate(pins, rehash=True)
            load_board(pins)
            for a, m in arms.items():
                print(f"{a}\t{m['toron']['sha256']}\t{m['toron']['staged_path']}\t{m['source_tree_id']}\t{m['recipe_digest']}")
            return PASS
        if mode == "cutoff":
            report = evaluate(pins, run, full=True, require_attempt2_consistency=False, end=False)
            for cell, entry in report.items():
                if entry["attempt1"]["over_cutoff"]:
                    print(cell)
            return PASS
        if mode == "rehearsal":
            digests = load_board(pins)[1]
            mismatches, unreadable = threshold3(run, digests)
            report = evaluate(pins, run, full=False)
            for cell, entry in report.items():
                for r in entry["attempt1"]["rows"]:
                    print(f"{cell}\t{r['arm']}\t{r['execute_ms']:.1f}\t{r['end_ms'] - r['start_ms']}")
            print(f"digest_mismatches {len(mismatches)} unreadable {len(unreadable)}")
            for m in mismatches + unreadable:
                print(f"MISMATCH {m}")
            return FAIL if (mismatches or unreadable) else PASS
        if mode == "final":
            out, code = final(pins, run)
            print(json.dumps(out, indent=1, sort_keys=True))
            print(f"VERDICT {out['verdict']} t1={out['threshold1_cells']} t2={out['threshold2']} "
                  f"t3={len(out['threshold3_mismatches'])} closed={out['closed_on_variability']}")
            return code
    except (Invalid, OSError, ValueError, KeyError, IndexError) as err:
        print(f"INVALID: {type(err).__name__}: {err}")
        return INVALID
    print(__doc__, file=sys.stderr)
    return USAGE


if __name__ == "__main__":
    sys.exit(main(sys.argv))
