#!/usr/bin/env python3
"""ADR 0770: the reader's negative controls on synthetic inputs.
usage: python3 -I -B s5_selftest.py /path/to/s5_reader.py
Each case builds a fresh synthetic world, mutates it, runs the reader's final (or gate) mode and
compares the exit code with the declared outcome. Prints one line per case; exit 0 iff all match."""
import hashlib
import importlib.util
import io
import json
import shutil
import sys
import tempfile
from contextlib import redirect_stdout
from pathlib import Path

spec = importlib.util.spec_from_file_location("s5_reader", sys.argv[1])
R = importlib.util.module_from_spec(spec)
spec.loader.exec_module(R)

CELLS = [f"q{n:02d}" for n in range(1, 23)]
BOOT = "0123456789abcdef0123456789abcdef"
SESSION = "2300"
LAUNCH = 1_800_000_000_000
TOKEN = "tok-selftest"
AFF = "0-15"
BOARD_AFF = "0-15"
LAUNCH_DIR = "/home/me/scratch/s5-pair/adr0770-packet-selftest"
HOST = "cpu_core=0-15 online=0-23 online_cores_not_at_cap=0"
FP = "fnv1a64:0fc5c06d19c5ed23"
LOCK_C, LOCK_T = "1" * 64, "2" * 64
LOCK_DIFF = """diff --git a/nilket/Cargo.lock b/nilket/Cargo.lock
--- a/nilket/Cargo.lock
+++ b/nilket/Cargo.lock
@@ -1,0 +2,3 @@
+[[package]]
+name = "nilket-primitives"
+version = "0.1.0"
@@ -9,0 +12,9 @@
+name = "toron-core"
+version = "0.1.0"
+name = "toron-core-host-check"
+version = "0.1.0"
+name = "toron-query-id"
+version = "0.1.0"
+ "toron-core",
"""


def sha(b):
    return hashlib.sha256(b).hexdigest()


class World:
    def __init__(self, root):
        self.root = root
        self.ctl = {c: [1000.0, 1002.0, 998.0, 1001.0, 999.0] for c in CELLS}
        self.trt = {c: [1000.0, 1001.0, 999.0, 1000.0, 1000.0] for c in CELLS}
        self.attempt2 = {}  # cell -> (controls, treatments)
        self.digest_override = {}  # row file -> digest
        self.row_mutations = []  # (row file, fn(row))
        self.schedule_mutation = None
        self.extra_rc = {}  # row file -> rc
        self.journal_mutation = None
        self.bounds_mutation = None
        self.manifest_mutation = None
        self.lock_diff = LOCK_DIFF
        self.gates_mutation = None
        self.host_end = HOST
        self.rehash_after = None  # None: the four expected lines
        self.cpu_end_mutation = None
        self.remove = []
        self.stop_after = None  # a cell: the schedule ends after it (a stopped run)

    def build(self):
        r = self.root
        (r / "stage").mkdir()
        ident = {}
        for arm, content, lock, tree in (("control", b"control exe", LOCK_C, "a" * 40),
                                         ("treatment", b"treatment exe", LOCK_T, "b" * 40)):
            exe = r / "stage" / sha(content)
            exe.write_bytes(content)
            m = {"source_tree_id": tree, "commit_hint": tree,
                 "recipe": {"profile": "release", "features": [], "target": "x86_64-unknown-linux-gnu",
                            "rustc_version": "rustc 1.98.1", "rustflags_sha256": "3" * 64, "cargo_lock_sha256": lock},
                 "harness": {"sha256": sha(content), "staged_path": str(exe)},
                 "toron": {"sha256": sha(content), "staged_path": str(exe)},
                 "untracked_build_inputs": []}
            if self.manifest_mutation:
                self.manifest_mutation(arm, m)
            data = R.encode_manifest(m)
            (r / f"{arm}.manifest").write_bytes(data)
            dec = R.decode_manifest(data)
            ident[arm] = dec
        board = [json.dumps({"kind": "artifact_header", "candidate_authority": True, "mode": "strict",
                             "scale_factor": 8.0, "memory_per_task": R.MEM, "spill_bytes_reserved": R.MEM,
                             "partition_work_concurrency_requested": 1, "dataset_verification": "full_hash",
                             "cpu_affinity_requested_provenance": "explicit", "cpu_affinity_requested": BOARD_AFF,
                             "dataset_manifest_fingerprint": FP, "data_source": "parquet"})]
        board += [json.dumps({"kind": "cell_summary", "engine": "toron", "query": c, "status": "pass",
                              "digest": f"D-{c}"}) for c in CELLS]
        (r / "board.jsonl").write_text("\n".join(board) + "\n")
        (r / "digests.tsv").write_text("".join(f"{c}\tD-{c}\n" for c in CELLS))
        (r / "lock.diff").write_text(self.lock_diff)
        pins = {"board": "board.jsonl", "board_sha256": R.sha256_file(r / "board.jsonl"),
                "digests": "digests.tsv", "digests_sha256": R.sha256_file(r / "digests.tsv"),
                "lock_diff": "lock.diff", "lock_diff_sha256": R.sha256_file(r / "lock.diff"),
                "cells": CELLS, "host_state": HOST, "launch_dir": LAUNCH_DIR,
                "cpus": {"count": 24, "offline": [], "cap_khz": 4500000},
                "coordinate": {"affinity": AFF, "board_affinity": BOARD_AFF, "fingerprint": FP, "data_source": "parquet"}}
        for arm, lock, tree in (("control", LOCK_C, "a" * 40), ("treatment", LOCK_T, "b" * 40)):
            pins[arm] = {"manifest": f"{arm}.manifest", "manifest_sha256": R.sha256_file(r / f"{arm}.manifest"),
                         "tree": tree, "lock_sha256": lock}
        (r / "pins.json").write_text(json.dumps(pins))
        run = r / "run"
        (run / "rows").mkdir(parents=True)
        (run / "journal").mkdir()
        (run / "token").write_text(TOKEN + "\n")
        (run / "host-start.txt").write_text(HOST + "\n")
        (run / "host-end.txt").write_text(self.host_end + "\n")
        cpus = []
        for n in range(24):
            hw = 3800000 if n >= 16 else (5100000 if n in (8, 9, 10, 11) else 5000000)
            cpus.append([f"cpu{n}", "online=1", f"scaling_max_freq={min(hw, 4500000)}", f"cpuinfo_max_freq={hw}"])
        (run / "host-start-cpus.tsv").write_text("".join("\t".join(c) + "\n" for c in cpus))
        if self.cpu_end_mutation:
            cpus = self.cpu_end_mutation(cpus)
        (run / "host-end-cpus.tsv").write_text("".join("\t".join(c) + "\n" for c in cpus))
        rehash = [f"{ident[a]['toron']['sha256']}  {ident[a]['toron']['staged_path']}" for a in ("control", "treatment")]
        rehash += [f"{R.sha256_file(r / f'{a}.manifest')}  {LAUNCH_DIR}/{a}.manifest" for a in ("control", "treatment")]
        (run / "rehash-before.txt").write_text("\n".join(rehash) + "\n")
        after = rehash if self.rehash_after is None else self.rehash_after
        (run / "rehash-after.txt").write_text("".join(x + "\n" for x in after))
        (run / "launch.env").write_text(f"ADR595_ATTEMPT_TOKEN={TOKEN}\nADR595_BOOT_ID={BOOT}\n"
                                        f"ADR595_DELAY_SECONDS=120\nADR595_LAUNCHER_SESSION_ID={SESSION}\n"
                                        f"ADR595_LAUNCH_UNIX_MS={LAUNCH}\n")
        (run / "start.txt").write_text(f"runner_start_unix_ms={LAUNCH + 120500}\nboot_id={BOOT}\n"
                                       f"cgroup_in_session_scope=false\ntimer_last_trigger_unix_ms={LAUNCH + 120100}\n")
        t = LAUNCH + 121000
        lines = []
        for attempt, cells in ((1, CELLS), (2, list(self.attempt2))):
            for cell in cells:
                ctl, trt = (self.ctl[cell], self.trt[cell]) if attempt == 1 else self.attempt2[cell]
                seq = [("warmup", "control", "-", "-", 0, "true", 1000.0), ("warmup", "treatment", "-", "-", 0, "true", 1000.0)]
                for p in range(5):
                    order = ("control", "treatment") if p % 2 == 0 else ("treatment", "control")
                    for pos, arm in enumerate(order):
                        seq.append(("pair", arm, str(p), str(pos), p, "false", (ctl if arm == "control" else trt)[p]))
                for idx, (phase, arm, pair, pos, ri, wu, ms) in enumerate(seq):
                    rf = R.row_name(attempt, cell, idx, arm)
                    row = {"status": "pass", "query": cell, "engine": "toron", "mode": "strict", "scale_factor": 8.0,
                           "memory_per_task": R.MEM, "spill_bytes_reserved": R.MEM,
                           "partition_work_concurrency_requested": 1, "diagnostics_disabled": True,
                           "cpu_affinity_requested": AFF, "cpu_affinity_requested_provenance": "explicit",
                           "cpu_affinity_observed": AFF, "dataset_verification": "full_hash",
                           "dataset_manifest_fingerprint": FP, "data_source": "parquet",
                           "evidence_identity": {"executable_sha256": ident[arm]["toron"]["sha256"],
                                                 "source_tree_id": ident[arm]["source_tree_id"],
                                                 "recipe_sha256": ident[arm]["recipe_digest"]},
                           "run_index": ri, "warmup": wu == "true", "execute_ms": ms,
                           "digest": self.digest_override.get(rf, f"D-{cell}")}
                    for target, fn in self.row_mutations:
                        if target == rf:
                            fn(row)
                    text = json.dumps(row) + "\n" if row is not None else ""
                    (run / rf).write_text(text)
                    rc = self.extra_rc.get(rf, 0)
                    lines.append([TOKEN, str(attempt), cell, phase, arm, pair, pos, str(ri), wu,
                                  f"{LAUNCH_DIR}/{arm}.manifest", ident[arm]["toron"]["sha256"], str(rc),
                                  str(t), str(t + 1100), rf])
                    t += 1200
        gate_cells = CELLS if not self.stop_after else CELLS[:CELLS.index(self.stop_after) + 1]
        gates = [[f"a{a}-{cell}", str(LAUNCH + 121000), "0", "38000", "0.05"]
                 for a, cs in ((1, gate_cells), (2, [] if self.stop_after else list(self.attempt2))) for cell in cs]
        if self.gates_mutation:
            gates = self.gates_mutation(gates)
        (run / "gates.tsv").write_text("".join("\t".join(g) + "\n" for g in gates))
        if self.stop_after:
            keep = CELLS[:CELLS.index(self.stop_after) + 1]
            for l in [l for l in lines if l[2] not in keep or l[1] != "1"]:
                (run / l[14]).unlink()
            lines = [l for l in lines if l[2] in keep and l[1] == "1"]
        made = {l[14] for l in lines}
        targets = set(self.digest_override) | set(self.extra_rc) | {t for t, _ in self.row_mutations}
        assert targets <= made, f"selftest mutation targets not generated: {sorted(targets - made)}"
        if self.schedule_mutation:
            lines = self.schedule_mutation(lines, run)
        (run / "schedule.tsv").write_text("".join("\t".join(l) + "\n" for l in lines))
        last = max(int(l[13]) for l in lines)
        bounds = {"since_unix_ms": LAUNCH - 2000, "until_unix_ms": last + 2000, "collection_start_unix_ms": last + 2500}
        if self.bounds_mutation:
            self.bounds_mutation(bounds)
        (run / "journal" / "bounds").write_text("".join(f"{k}={v}\n" for k, v in bounds.items()))
        (run / "journal" / "rc").write_text("0\n")
        (run / "journal" / "stderr").write_text("")
        entries = [{"__REALTIME_TIMESTAMP": str((LAUNCH + 400) * 1000), "_SYSTEMD_UNIT": "systemd-logind.service",
                    "MESSAGE": f"Session {SESSION} logged out", "_BOOT_ID": BOOT},
                   {"__REALTIME_TIMESTAMP": str((LAUNCH + 60000) * 1000), "_SYSTEMD_UNIT": "cron.service",
                    "MESSAGE": "unrelated", "_BOOT_ID": BOOT}]
        if self.journal_mutation:
            entries = self.journal_mutation(entries, run, last)
        (run / "journal" / "journal.jsonl").write_text("".join(json.dumps(e) + "\n" for e in entries))
        for name in self.remove:
            (run / name).unlink()
        return r / "pins.json", run


def final_code(world):
    pins, run = world.build()
    buf = io.StringIO()
    with redirect_stdout(buf):
        code = R.main(["s5_reader.py", "final", "--pins", str(pins), "--run", str(run)])
    return code, reason(buf.getvalue())


def reason(text):
    lines = text.strip().splitlines()
    try:
        out = json.loads("\n".join(lines[:-1]))
    except ValueError:
        return lines[-1][:200]
    why = out.get("invalid") or out.get("fail_by") or (out.get("launch") or {}).get("reasons") or ""
    return f"{lines[-1][:60]} :: {str(why)[:150]}"


def gate_code(world):
    pins, run = world.build()
    buf = io.StringIO()
    with redirect_stdout(buf):
        code = R.main(["s5_reader.py", "gate", "--pins", str(pins), "--run", str(run)])
    return code, (buf.getvalue().strip().splitlines() or [""])[-1][:160]


def cutoff_code(world):
    """Pass 1 only, as the runner calls cutoff: no attempt 2, no end records yet."""
    world.attempt2 = {}
    world.remove += ["host-end.txt", "host-end-cpus.tsv", "rehash-after.txt"]
    pins, run = world.build()
    (run / "journal").rename(run / "journal-not-yet")
    buf = io.StringIO()
    with redirect_stdout(buf):
        code = R.main(["s5_reader.py", "cutoff", "--pins", str(pins), "--run", str(run)])
    out = buf.getvalue().strip()
    return (code if out == "q05" or code != 0 else 9), out[:160]


def relocated_code(world):
    """The verdict replayed from a copy of the packet in another local directory."""
    pins, run = world.build()
    other = world.root / "replay-copy"
    other.mkdir()
    for f in ("pins.json", "board.jsonl", "digests.tsv", "lock.diff", "control.manifest", "treatment.manifest"):
        shutil.copy(world.root / f, other / f)
    buf = io.StringIO()
    with redirect_stdout(buf):
        code = R.main(["s5_reader.py", "final", "--pins", str(other / "pins.json"), "--run", str(run)])
    return code, reason(buf.getvalue())


def setrow(rf, key, value):
    return (rf, lambda row: row.__setitem__(key, value))


def cases():
    q05 = "q05"
    c = []

    def case(name, want, fn, runner=final_code):
        c.append((name, want, fn, runner))

    case("clean synthetic run", R.PASS, lambda w: None)
    case("relocated replay (local packet copy elsewhere)", R.PASS, lambda w: None, relocated_code)

    def over(w):
        w.ctl[q05] = [950.0, 1000.0, 1000.0, 1000.0, 1050.0]
    case("cutoff on pass 1 without end records lists q05", R.PASS, over, cutoff_code)
    case("flipped control-warmup digest", R.FAIL, lambda w: w.digest_override.update({R.row_name(1, q05, 0, "control"): "X"}))
    case("flipped treatment paired digest", R.FAIL, lambda w: w.digest_override.update({R.row_name(1, q05, 3, "treatment"): "X"}))

    def mismatch_then_clean_rerun(w):
        w.ctl[q05] = [950.0, 1000.0, 1000.0, 1000.0, 1050.0]
        w.attempt2[q05] = ([1000.0] * 5, [1000.0] * 5)
        w.digest_override[R.row_name(1, q05, 3, "treatment")] = "X"
    case("first-attempt digest mismatch with a clean rerun", R.FAIL, mismatch_then_clean_rerun)
    case("threshold 1 tripped", R.FAIL, lambda w: w.trt.__setitem__(q05, [x + 50 for x in w.ctl[q05]]))

    def t2(w):
        for cell in CELLS:
            w.trt[cell] = [w.ctl[cell][i] + d for i, d in enumerate([30, 30, -1, 30, 30])]
    case("threshold 2 tripped", R.FAIL, t2)

    def closed_t2(w):
        w.ctl[q05] = [950.0, 1000.0, 1000.0, 1000.0, 1050.0]
        w.attempt2[q05] = ([950.0, 1000.0, 1000.0, 1000.0, 1050.0], [1250.0, 1300.0, 1300.0, 1300.0, 1350.0])
    case("closed_on_variability cell still tripping threshold 2", R.FAIL, closed_t2)

    def rc124_mismatch(w):
        rf = R.row_name(1, q05, 5, "control")
        w.extra_rc[rf] = 124
        w.digest_override[rf] = "X"
    case("rc 124 with a mismatched digest", R.FAIL, rc124_mismatch)

    def recovers(w):
        w.ctl[q05] = [950.0, 1000.0, 1000.0, 1000.0, 1050.0]
        w.attempt2[q05] = ([1000.0, 1001.0, 999.0, 1000.0, 1000.0], [1000.0] * 5)
    case("over the cutoff, recovers on rerun", R.PASS, recovers)

    def stays_over(w):
        w.ctl[q05] = [950.0, 1000.0, 1000.0, 1000.0, 1050.0]
        w.attempt2[q05] = ([950.0, 1000.0, 1000.0, 1000.0, 1050.0], [1160.0, 1210.0, 1210.0, 1210.0, 1260.0])
    case("stays over the cutoff, exempt from threshold 1", R.PASS, stays_over)

    def suffixed(w):
        def j(entries, run, last):
            entries[0]["MESSAGE"] = f"Session {SESSION} logged out. Waiting for processes to exit."
            return entries
        w.journal_mutation = j
    case("suffixed logout message", R.PASS, suffixed)

    case("wrong identity", R.INVALID, lambda w: w.row_mutations.append(
        (R.row_name(1, q05, 6, "control"), lambda row: row["evidence_identity"].__setitem__("executable_sha256", "9" * 64))))

    def wrong_manifest(w):
        def s(lines, run):
            lines[7][9] = "/elsewhere/control.manifest"
            return lines
        w.schedule_mutation = s
    case("wrong launched manifest", R.INVALID, wrong_manifest)

    def missing(w):
        def s(lines, run):
            (run / lines[30][14]).unlink()
            return lines[:30] + lines[31:]
        w.schedule_mutation = s
    case("missing row", R.INVALID, missing)

    def duplicate(w):
        def s(lines, run):
            return lines[:31] + [lines[30]] + lines[31:]
        w.schedule_mutation = s
    case("duplicate row", R.INVALID, duplicate)

    def reordered(w):
        def s(lines, run):
            lines[4], lines[5] = lines[5], lines[4]
            return lines
        w.schedule_mutation = s
    case("reordered pairs", R.INVALID, reordered)
    case("malformed row", R.INVALID, lambda w: w.row_mutations.append((R.row_name(1, q05, 2, "control"), lambda row: row.clear())))

    def extra_rerun(w):
        w.attempt2[q05] = ([1000.0] * 5, [1000.0] * 5)
    case("attempt-2 set unequal to the recomputed set", R.INVALID, extra_rerun)
    case("rc 124 with one passing row", R.INVALID, lambda w: w.extra_rc.update({R.row_name(1, q05, 5, "control"): 124}))

    case("gate: clean manifests", R.PASS, lambda w: None, gate_code)
    case("gate: lock diff changes a checksum line", R.INVALID,
         lambda w: setattr(w, "lock_diff", LOCK_DIFF + '+checksum = "abc"\n'), gate_code)
    case("gate: lock diff removes a line", R.INVALID, lambda w: setattr(w, "lock_diff", LOCK_DIFF + '-name = "x"\n'), gate_code)
    case("gate: lock diff adds a source line", R.INVALID,
         lambda w: setattr(w, "lock_diff", LOCK_DIFF + '+source = "registry+x"\n'), gate_code)
    for field, value in (("profile", "dev"), ("target", "aarch64"), ("rustc_version", "rustc 1.99"),
                         ("rustflags_sha256", "4" * 64), ("features", ["x"])):
        case(f"gate: recipe {field} differs", R.INVALID,
             (lambda f, v: lambda w: setattr(w, "manifest_mutation",
                                             lambda arm, m: arm == "treatment" and m["recipe"].__setitem__(f, v)))(field, value),
             gate_code)
    case("gate: lock hash not the pinned one", R.INVALID, lambda w: setattr(
        w, "manifest_mutation", lambda arm, m: arm == "control" and m["recipe"].__setitem__("cargo_lock_sha256", "5" * 64)), gate_code)
    case("gate: harness differs from toron", R.INVALID, lambda w: setattr(
        w, "manifest_mutation", lambda arm, m: arm == "control" and m["harness"].__setitem__("sha256", "6" * 64)), gate_code)
    case("gate: untracked build inputs", R.INVALID, lambda w: setattr(
        w, "manifest_mutation", lambda arm, m: arm == "treatment" and m.__setitem__("untracked_build_inputs", ["x"])), gate_code)
    case("gate: recipe digest not the recipe's", R.INVALID, lambda w: setattr(
        w, "manifest_mutation", lambda arm, m: arm == "treatment" and m.__setitem__("recipe_digest", "7" * 64)), gate_code)
    case("gate: same source tree", R.INVALID, lambda w: setattr(
        w, "manifest_mutation", lambda arm, m: arm == "treatment" and m.__setitem__("source_tree_id", "a" * 40)), gate_code)

    def same_exe(w):
        def mm(arm, m):
            if arm == "treatment":
                m["toron"] = dict(m["toron"], sha256=sha(b"control exe"), staged_path=str(w.root / "stage" / sha(b"control exe")))
                m["harness"] = dict(m["toron"])
        w.manifest_mutation = mm
    case("gate: same executable", R.INVALID, same_exe, gate_code)

    def stale_exe(w):
        def mm(arm, m):
            if arm == "control":
                Path(m["toron"]["staged_path"]).write_bytes(b"tampered")
        w.manifest_mutation = mm
    case("gate: staged executable does not re-hash", R.INVALID, stale_exe, gate_code)

    def no_logout(w):
        w.journal_mutation = lambda entries, run, last: entries[1:]
    case("no launcher logout", R.WITHHELD, no_logout)

    def t1(w):
        w.trt[q05] = [x + 50 for x in w.ctl[q05]]

    def dirty(w):
        w.journal_mutation = lambda entries, run, last: entries + [{
            "__REALTIME_TIMESTAMP": str((last - 5000) * 1000), "_SYSTEMD_UNIT": "sshd-session",
            "MESSAGE": "x", "_BOOT_ID": BOOT}]

    def digest_timing_dirty(w):
        t1(w); dirty(w)
        w.digest_override[R.row_name(1, "q09", 7, "treatment")] = "X"
    case("digest mismatch + timing trip + dirty window", R.FAIL, digest_timing_dirty)

    def timing_timeout(w):
        t1(w)
        w.extra_rc[R.row_name(1, "q09", 5, "control")] = 124
    case("threshold 1 tripped + a child timed out", R.INVALID, timing_timeout)

    def timing_dirty(w):
        t1(w); dirty(w)
    case("threshold 1 tripped + session in the window", R.WITHHELD, timing_dirty)
    case("host changed by the end (CPU 8 went offline)", R.INVALID,
         lambda w: setattr(w, "host_end", HOST.replace("online=0-23", "online=0-7,9-23")))
    case("staged executable changed during the run", R.INVALID, lambda w: setattr(
        w, "rehash_after", ["0" * 64 + "  " + str(w.root / "stage" / sha(b"control exe"))]))
    case("empty rehash-after", R.INVALID, lambda w: setattr(w, "rehash_after", []))
    case("missing host-end-cpus.tsv", R.INVALID, lambda w: w.remove.append("host-end-cpus.tsv"))
    case("missing rehash-after.txt", R.INVALID, lambda w: w.remove.append("rehash-after.txt"))
    case("CPU record incomplete (23 lines)", R.INVALID, lambda w: setattr(w, "cpu_end_mutation", lambda c: c[:23]))
    case("CPU 8 offline at the end", R.INVALID, lambda w: setattr(
        w, "cpu_end_mutation", lambda c: [x if x[0] != "cpu8" else ["cpu8", "online=0", "scaling_max_freq=-", "cpuinfo_max_freq=-"] for x in c]))
    case("E-core scaling above its hardware max", R.INVALID, lambda w: setattr(
        w, "cpu_end_mutation", lambda c: [x if x[0] != "cpu20" else ["cpu20", "online=1", "scaling_max_freq=4500000", "cpuinfo_max_freq=3800000"] for x in c]))
    case("P-core uncapped (5.1 GHz)", R.INVALID, lambda w: setattr(
        w, "cpu_end_mutation", lambda c: [x if x[0] != "cpu10" else ["cpu10", "online=1", "scaling_max_freq=5100000", "cpuinfo_max_freq=5100000"] for x in c]))
    case("row without run_index", R.INVALID, lambda w: w.row_mutations.append((R.row_name(1, "q05", 2, "control"), lambda row: row.pop("run_index"))))
    case("row without warmup", R.INVALID, lambda w: w.row_mutations.append((R.row_name(1, "q05", 3, "treatment"), lambda row: row.pop("warmup"))))
    case("row warmup as 1, not a bool", R.INVALID, lambda w: w.row_mutations.append((R.row_name(1, "q05", 0, "control"), lambda row: row.update(warmup=1))))
    case("row run_index as a string", R.INVALID, lambda w: w.row_mutations.append((R.row_name(1, "q05", 4, "treatment"), lambda row: row.update(run_index="1"))))
    case("launched from another host path", R.INVALID, lambda w: setattr(w, "schedule_mutation", lambda lines, run: [
        l if i != 9 else l[:9] + ["/home/me/scratch/s5-pair/elsewhere/control.manifest"] + l[10:] for i, l in enumerate(lines)]))
    case("run stopped early, partial receipt", R.INVALID, lambda w: setattr(w, "stop_after", "q03"))

    def stopped_with_mismatch(w):
        w.stop_after = "q03"
        w.digest_override[R.row_name(1, "q02", 6, "control")] = "X"
    case("run stopped early with a digest mismatch", R.FAIL, stopped_with_mismatch)
    case("row affinity 0-23 (E-cores included), not the pinned 0-15", R.INVALID, lambda w: w.row_mutations.append(
        (R.row_name(1, "q05", 2, "control"), lambda row: row.update(cpu_affinity_observed="0-23"))))
    case("missing start-gate sample", R.INVALID, lambda w: setattr(w, "gates_mutation", lambda g: g[:5] + g[6:]))
    case("failing start-gate sample (load 0.5)", R.INVALID,
         lambda w: setattr(w, "gates_mutation", lambda g: [x if x[0] != "a1-q05" else x[:4] + ["0.5"] for x in g]))
    case("refused start-gate sample", R.INVALID,
         lambda w: setattr(w, "gates_mutation", lambda g: [x if x[0] != "a1-q05" else x + ["REFUSED"] for x in g]))
    case("hot start-gate sample (46 C)", R.INVALID,
         lambda w: setattr(w, "gates_mutation", lambda g: [x if x[0] != "a1-q05" else x[:3] + ["46000", x[4]] for x in g]))

    def other_session(w):
        def j(entries, run, last):
            entries[0]["MESSAGE"] = "Session 2301 logged out"
            return entries
        w.journal_mutation = j
    case("logout for another session id", R.WITHHELD, other_session)

    def outside(w):
        def j(entries, run, last):
            entries[0]["__REALTIME_TIMESTAMP"] = str((LAUNCH - 5000) * 1000)
            return entries
        w.journal_mutation = j
    case("logout outside the interval", R.WITHHELD, outside)

    def session_in_window(w):
        def j(entries, run, last):
            return entries + [{"__REALTIME_TIMESTAMP": str((last - 5000) * 1000), "_SYSTEMD_UNIT": "session-7.scope",
                               "MESSAGE": "x", "_BOOT_ID": BOOT}]
        w.journal_mutation = j
    case("session entry in the window", R.WITHHELD, session_in_window)

    def truncated(w):
        def j(entries, run, last):
            (run / "journal" / "rc").write_text("124\n")
            return entries
        w.journal_mutation = j
    case("degraded collection (rc 124)", R.WITHHELD, truncated)

    def malformed_journal(w):
        def j(entries, run, last):
            return entries + ["not json"]
        w.journal_mutation = lambda entries, run, last: entries + [{"no": "timestamp"}]
    case("degraded collection (malformed record)", R.WITHHELD, malformed_journal)
    case("collection started before until", R.WITHHELD,
         lambda w: setattr(w, "bounds_mutation", lambda b: b.__setitem__("collection_start_unix_ms", b["until_unix_ms"] - 1)))
    case("collection does not cover the window", R.WITHHELD,
         lambda w: setattr(w, "bounds_mutation", lambda b: b.__setitem__("until_unix_ms", b["until_unix_ms"] - 3000)))
    return c


def main():
    failures = 0
    for name, want, fn, runner in cases():
        root = Path(tempfile.mkdtemp(prefix="s5-selftest-"))
        try:
            w = World(root)
            fn(w)
            got, last = runner(w)
        finally:
            shutil.rmtree(root)
        ok = got == want
        failures += not ok
        print(f"{'ok  ' if ok else 'FAIL'} want {want} got {got}  {name}  | {last}")
    print(f"selftest: {failures} mismatches")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
