#!/bin/bash
# ADR 0770 (Track 2 R0, S5): the SF8 pair runner. Runs ON the pinned host (bigfoot since Amendment 2)
# inside one delayed transient
# systemd --user unit (ADR 595). Spawns each arm's staged executable directly with the ADR 588
# arm environment, as the ADR 597 driver does (toron-tpch main.rs:2843-2880), never a cargo build.
# usage: s5_run.sh <full|rehearsal> <token> <packet-dir>
set -u
MODE="$1"; TOKEN="$2"; PKT=$(cd "$3" && pwd -P) || exit 2
case "$MODE" in full|rehearsal) ;; *) echo "mode must be full or rehearsal"; exit 2 ;; esac
RUNROOT=$HOME/scratch/s5-pair  # outside any checkout (Amendment 2)
cd "$RUNROOT" || exit 2
T=target/tpch
RUN=$T/adr0770-$MODE-$TOKEN
SCR=$RUNROOT/$T/adr0770-join-spill
PINS=$PKT/pins.json
READER=(python3 -I -B "$PKT/s5_reader.py")
[ -e "$RUN" ] && { echo "run directory $RUN exists"; exit 2; }
mkdir -p "$RUN/rows" "$RUN/journal" "$SCR" || exit 2
LOG=$RUN/runner.log
now_ms() { date +%s%N | cut -c1-13; }
CHILDREN_STARTED=0; FINALIZING=0
# A stop before any child just exits. A stop after children have run still finalizes, so the
# partial receipt gets the digest-first accounting (ADR 0770): end records, journal, reader.
stop() {
	echo "STOP $1" | tee -a "$LOG"
	if [ "$CHILDREN_STARTED" = 1 ] && [ "$FINALIZING" = 0 ]; then finalize "stopped: $1"; fi
	exit "${2:-3}"
}

# ---- launch record ------------------------------------------------------------------------
RUNNER_START=$(now_ms)
printf '%s\n' "$TOKEN" > "$RUN/token"
env | grep '^ADR595_' | LC_ALL=C sort > "$RUN/launch.env"
[ "$(grep -c '^ADR595_' "$RUN/launch.env")" = 5 ] || stop "launch environment incomplete" 4
[ "$(sed -n 's/^ADR595_ATTEMPT_TOKEN=//p' "$RUN/launch.env")" = "$TOKEN" ] || stop "token differs from the launch environment" 4
CG=$(cat /proc/self/cgroup)
UNIT=$(printf '%s\n' "$CG" | sed -n 's#^0::.*/\([^/]*\.service\)$#\1#p')
IN_SESSION=false; case "$CG" in *session-*.scope*) IN_SESSION=true ;; esac
TRIG=$(systemctl --user show "${UNIT%.service}.timer" -p LastTriggerUSec --value 2>/dev/null)
TRIG_MS=$( [ -n "$TRIG" ] && [ "$TRIG" != n/a ] && date -d "$TRIG" +%s%N | cut -c1-13 )
{
	echo "runner_start_unix_ms=$RUNNER_START"
	echo "boot_id=$(cat /proc/sys/kernel/random/boot_id)"
	echo "unit=$UNIT"
	echo "cgroup_in_session_scope=$IN_SESSION"
	echo "timer_last_trigger_unix_ms=${TRIG_MS:-}"
	echo "cgroup=$(printf '%s' "$CG" | tr '\n' ' ')"
	echo "mode=$MODE"
	echo "pins_sha256=$(sha256sum "$PINS" | cut -c1-64)"
	echo "reader_sha256=$(sha256sum "$PKT/s5_reader.py" | cut -c1-64)"
	echo "runner_sha256=$(sha256sum "$0" | cut -c1-64)"
	echo "run_root=$RUNROOT"
} > "$RUN/start.txt"

# ---- the coordinate (ADR 621's common block) ------------------------------------------------
for v in $(env | grep -oE '^TORON_[A-Z0-9_]+'); do unset "$v"; done
AFF=$(python3 -I -B -c 'import json,sys;print(json.load(open(sys.argv[1]))["coordinate"]["affinity"])' "$PINS")
CAP=$(python3 -I -B -c 'import json,sys;print(json.load(open(sys.argv[1]))["cpus"]["cap_khz"])' "$PINS")
HOST_WANT=$(python3 -I -B -c 'import json,sys;print(json.load(open(sys.argv[1]))["host_state"])' "$PINS")
case "$AFF" in ''|*[!0-9,-]*) stop "pinned affinity unreadable" 2 ;; esac
case "$CAP" in ''|*[!0-9]*) stop "pinned cap unreadable" 2 ;; esac
[ -n "$HOST_WANT" ] || stop "pinned host state unreadable" 2
export TORON_TPCH_CPU_AFFINITY=$AFF TORON_TPCH_MEMORY_PER_TASK=2147483648 \
	TORON_TPCH_SPILL_BYTES_RESERVED=2147483648 TORON_PARTITION_PARALLELISM=1 \
	TORON_JOIN_SPILL_DIR=$SCR
# bigfoot: all 24 CPUs online, every core capped at 4.5 GHz by cpu-maxfreq.service; the rule is
# scaling_max_freq = min(cap, cpuinfo_max_freq), so the E-cores read their own 3.8 GHz maximum. The cap,
# the affinity and the host state come from pins.json, and the host must read exactly so at the start and the end.
host_state() {
	local d bad=0
	for d in /sys/devices/system/cpu/cpu[0-9]*; do
		[ "$(cat "$d/online" 2>/dev/null || echo 1)" = 1 ] || continue
		local hw cap; hw=$(cat "$d/cpufreq/cpuinfo_max_freq" 2>/dev/null); cap=$CAP
		[ -n "$hw" ] && [ "$hw" -lt "$cap" ] && cap=$hw
		[ "$(cat "$d/cpufreq/scaling_max_freq" 2>/dev/null)" = "$cap" ] || bad=$((bad + 1))
	done
	echo "cpu_core=$(cat /sys/devices/cpu_core/cpus) online=$(cat /sys/devices/system/cpu/online) online_cores_not_at_cap=$bad"
}
host_cpus() {
	local d
	for d in /sys/devices/system/cpu/cpu[0-9]*; do
		printf '%s\tonline=%s\tscaling_max_freq=%s\tcpuinfo_max_freq=%s\n' "${d##*/}" "$(cat "$d/online" 2>/dev/null || echo 1)" \
			"$(cat "$d/cpufreq/scaling_max_freq" 2>/dev/null || echo -)" "$(cat "$d/cpufreq/cpuinfo_max_freq" 2>/dev/null || echo -)"
	done | LC_ALL=C sort -V
}
host_state > "$RUN/host-start.txt"
host_cpus > "$RUN/host-start-cpus.tsv"
[ "$(cat "$RUN/host-start.txt")" = "$HOST_WANT" ] || stop "host state is not the planned one: $(cat "$RUN/host-start.txt")" 2
env | grep '^TORON_' | LC_ALL=C sort > "$RUN/coordinate.env"

# ---- the manifest gate, once, before any child -------------------------------------------
"${READER[@]}" gate --pins "$PINS" --run "$RUN" > "$RUN/gate.txt" 2>&1 || stop "manifest gate refused" 3
CTL_SHA=$(awk -F'\t' '$1=="control"{print $2}' "$RUN/gate.txt"); CTL_EXE=$(awk -F'\t' '$1=="control"{print $3}' "$RUN/gate.txt")
TRT_SHA=$(awk -F'\t' '$1=="treatment"{print $2}' "$RUN/gate.txt"); TRT_EXE=$(awk -F'\t' '$1=="treatment"{print $3}' "$RUN/gate.txt")
CTL_MF=$(python3 -I -B -c 'import json,sys,pathlib;p=pathlib.Path(sys.argv[1]);j=json.loads(p.read_text());m=pathlib.Path(j["control"]["manifest"]);print(m if m.is_absolute() else p.parent/m)' "$PINS")
TRT_MF=$(python3 -I -B -c 'import json,sys,pathlib;p=pathlib.Path(sys.argv[1]);j=json.loads(p.read_text());m=pathlib.Path(j["treatment"]["manifest"]);print(m if m.is_absolute() else p.parent/m)' "$PINS")
[ ${#CTL_SHA} = 64 ] && [ ${#TRT_SHA} = 64 ] && [ -x "$CTL_EXE" ] && [ -x "$TRT_EXE" ] || stop "gate output incomplete" 3
LAUNCH_DIR=$(python3 -I -B -c 'import json,sys;print(json.load(open(sys.argv[1]))["launch_dir"])' "$PINS")
[ "$PKT" = "$LAUNCH_DIR" ] || stop "packet directory $PKT is not the approved $LAUNCH_DIR" 2
echo "packet_dir=$PKT" >> "$RUN/start.txt"
sha256sum "$CTL_EXE" "$TRT_EXE" "$CTL_MF" "$TRT_MF" > "$RUN/rehash-before.txt"

# ---- host preconditions (the driver's) --------------------------------------------------
systemctl --user is-active --quiet nilket-local.service && stop "nilket-local.service is active" 3
ss -Hlun 'sport = :7742' | grep -q . && stop "UDP 7742 is bound" 3

LEFT_PATTERN="$CTL_SHA|$TRT_SHA|release/toron-bench|perf stat"
scratch_entries() {
	[ -d "$SCR" ] && [ -r "$SCR" ] || { echo unverified; return; }
	local listing; listing=$(ls -A "$SCR") || { echo unverified; return; }
	[ -z "$listing" ] && echo 0 || printf '%s\n' "$listing" | wc -l
}
isolated() {
	local left scratch; left=$(pgrep -fc "$LEFT_PATTERN" || true); scratch=$(scratch_entries)
	echo "$1 leftover_children=$left scratch_entries=$scratch" >> "$LOG"
	[ "$left" = 0 ] && [ "$scratch" = 0 ] || stop "isolation not verified at $1" 3
}
package_temp() {
	local d n
	for d in /sys/class/hwmon/hwmon*; do
		[ "$(cat "$d/name" 2>/dev/null)" = coretemp ] || continue
		for n in "$d"/temp*_label; do
			[ "$(cat "$n")" = "Package id 0" ] && { cat "${n%_label}_input"; return 0; }
		done
	done
	echo unreadable
}
# The ADR 593 start gate, checked every 5 s for at most 600 s before each cell-attempt.
settle() {
	local label=$1 waited=0 temp load
	while :; do
		temp=$(package_temp); load=$(cut -d' ' -f1 /proc/loadavg)
		if [ "$temp" != unreadable ] && [ "$temp" -le 45000 ] && awk -v l="$load" 'BEGIN{exit !(l < 0.3)}'; then
			printf '%s\t%s\t%s\t%s\t%s\n' "$label" "$(now_ms)" "$waited" "$temp" "$load" >> "$RUN/gates.tsv"
			return 0
		fi
		[ "$waited" -ge 600 ] && { printf '%s\t%s\t%s\t%s\t%s\tREFUSED\n' "$label" "$(now_ms)" "$waited" "$temp" "$load" >> "$RUN/gates.tsv"; stop "start gate not met for $label" 3; }
		sleep 5; waited=$((waited + 5))
	done
}
child_timeout() {
	local cell=$1
	if [ "$MODE" = full ]; then awk -F'\t' -v c="$cell" '$1==c{print $2}' "$PKT/timeouts.tsv"; else echo 1200; fi
}
# one child: the arm's staged executable directly, with exactly the ADR 588 arm environment.
child() {
	local attempt=$1 cell=$2 idx=$3 phase=$4 arm=$5 pair=$6 position=$7 run_index=$8 warmup=$9
	local exe mf sha row start rc end tmo extra=()
	CHILDREN_STARTED=1
	if [ "$arm" = control ]; then exe=$CTL_EXE; mf=$CTL_MF; sha=$CTL_SHA; else exe=$TRT_EXE; mf=$TRT_MF; sha=$TRT_SHA; fi
	[ "$warmup" = true ] && extra=(--warmup-run)
	row=$(printf 'rows/a%s-%s-%02d-%s.json' "$attempt" "$cell" "$idx" "$arm")
	tmo=$(child_timeout "$cell"); [ -n "$tmo" ] || stop "no timeout for $cell" 2
	start=$(now_ms)
	TORON_TPCH_BUILD_MANIFEST=$mf TORON_TPCH_TORON_BIN=$exe timeout -k 30 "$tmo" taskset -c "$AFF" "$exe" \
		perf-run-one --engine toron --query "$cell" --mode strict --sf 8 --run-index "$run_index" \
		--data-source parquet --data-dir "$T/data" "${extra[@]}" > "$RUN/$row" 2> "$RUN/${row%.json}.stderr"
	rc=$?
	end=$(now_ms)
	mv "$RUN/${row%.json}.stderr" "$RUN/stderr-$(basename "${row%.json}").log"
	printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n' "$TOKEN" "$attempt" "$cell" "$phase" "$arm" \
		"$pair" "$position" "$run_index" "$warmup" "$mf" "$sha" "$rc" "$start" "$end" "$row" >> "$RUN/schedule.tsv"
	isolated "a$attempt-$cell-$idx-$arm"
	[ "$rc" = 0 ] || stop "child a$attempt $cell $idx $arm rc $rc" 3
}
run_cell() {
	local attempt=$1 cell=$2 idx=0 p
	settle "a$attempt-$cell"
	child "$attempt" "$cell" $idx warmup control - - 0 true; idx=$((idx + 1))
	child "$attempt" "$cell" $idx warmup treatment - - 0 true; idx=$((idx + 1))
	[ "$MODE" = full ] || return 0
	for p in 0 1 2 3 4; do
		if [ $((p % 2)) = 0 ]; then
			child "$attempt" "$cell" $idx pair control "$p" 0 "$p" false; idx=$((idx + 1))
			child "$attempt" "$cell" $idx pair treatment "$p" 1 "$p" false; idx=$((idx + 1))
		else
			child "$attempt" "$cell" $idx pair treatment "$p" 0 "$p" false; idx=$((idx + 1))
			child "$attempt" "$cell" $idx pair control "$p" 1 "$p" false; idx=$((idx + 1))
		fi
	done
}

finalize() {
	FINALIZING=1
	echo "finalize: $1" >> "$LOG"
	sha256sum "$CTL_EXE" "$TRT_EXE" "$CTL_MF" "$TRT_MF" > "$RUN/rehash-after.txt"
	host_state > "$RUN/host-end.txt"
	host_cpus > "$RUN/host-end-cpus.tsv"
	cmp -s "$RUN/rehash-before.txt" "$RUN/rehash-after.txt" || echo "staged files changed during the run" >> "$LOG"
	# The journal: collected only after its upper bound has passed.
	local launch_ms last_end since until collect_start
	launch_ms=$(sed -n 's/^ADR595_LAUNCH_UNIX_MS=//p' "$RUN/launch.env")
	last_end=$(awk -F'\t' '{print $14}' "$RUN/schedule.tsv" 2>/dev/null | LC_ALL=C sort -n | tail -1)
	last_end=${last_end:-$(now_ms)}  # a child stopped before its schedule line was written
	since=$((launch_ms - 2000)); until=$((last_end + 2000))
	while [ "$(now_ms)" -le "$until" ]; do sleep 1; done
	collect_start=$(now_ms)
	timeout 120 journalctl --system -o json -q --no-pager \
		--since "@$((since / 1000)).$(printf '%03d' $((since % 1000)))" \
		--until "@$((until / 1000)).$(printf '%03d' $((until % 1000)))" \
		2> "$RUN/journal/stderr" | head -c $((64 * 1024 * 1024 + 1)) > "$RUN/journal/journal.jsonl"
	echo "${PIPESTATUS[0]}" > "$RUN/journal/rc"
	printf 'since_unix_ms=%s\nuntil_unix_ms=%s\ncollection_start_unix_ms=%s\n' "$since" "$until" "$collect_start" > "$RUN/journal/bounds"
	if [ "$MODE" = full ]; then
		"${READER[@]}" final --pins "$PINS" --run "$RUN" > "$RUN/verdict.json" 2>&1; echo "$?" > "$RUN/verdict.exit"
	else
		"${READER[@]}" rehearsal --pins "$PINS" --run "$RUN" > "$RUN/rehearsal.txt" 2>&1; echo "$?" > "$RUN/rehearsal.exit"
	fi
	echo "runner done $(now_ms)" >> "$LOG"
}

CELLS=$(python3 -I -B -c 'import json,sys;print(" ".join(json.load(open(sys.argv[1]))["cells"]))' "$PINS")
isolated start
for cell in $CELLS; do run_cell 1 "$cell"; done
echo "pass1 complete" >> "$LOG"
if [ "$MODE" = full ]; then
	"${READER[@]}" cutoff --pins "$PINS" --run "$RUN" > "$RUN/rerun-set.txt" 2> "$RUN/rerun-set.stderr" || stop "cutoff read failed" 3
	for cell in $(cat "$RUN/rerun-set.txt"); do run_cell 2 "$cell"; done
	echo "reruns complete: $(tr '\n' ' ' < "$RUN/rerun-set.txt")" >> "$LOG"
fi
finalize "complete"
exit 0
