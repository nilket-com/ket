#!/bin/bash
# ADR 0770: runs ON the pinned host (bigfoot since Amendment 2) in one SSH session. Verifies the packet, records the host, schedules
# the delayed transient unit (ADR 595: 120 s, AccuracySec=1s), and exits so the session logs out
# before the first child. usage: s5_launch.sh <full|rehearsal> <token> <packet-dir> <runtime-max-sec>
set -eu
MODE="$1"; TOKEN="$2"; PKT="$3"; MAXSEC="$4"
case "$MODE" in full|rehearsal) ;; *) echo "mode must be full or rehearsal"; exit 2 ;; esac
case "$MAXSEC" in ''|*[!0-9]*) echo "runtime-max-sec must be an integer"; exit 2 ;; esac
RUNROOT=$HOME/scratch/s5-pair
cd "$RUNROOT"
(cd "$PKT" && sha256sum -c --quiet --strict SHA256SUMS) || { echo "packet does not verify"; exit 2; }
# bigfoot is also the build host: never schedule over a build.
BUSY=$(pgrep -x 'cargo|rustc|cargo-nextest|cc1|cc1plus|ld|ld.lld|mold' | tr '\n' ' ')
if [ -n "$BUSY" ]; then
	echo "build processes are running on bigfoot; not scheduling:"; ps -o pid,etime,args -p $BUSY; exit 2
fi
R=target/tpch/adr0770-host-record/$MODE-$TOKEN
UNIT=adr0770-$MODE-$TOKEN
[ -e "$R" ] && { echo "host record $R exists"; exit 2; }
[ -e "target/tpch/adr0770-$MODE-$TOKEN" ] && { echo "run directory exists"; exit 2; }
mkdir -p "$R"
SID=$(loginctl show-session "$XDG_SESSION_ID" -p Id --value 2>/dev/null || echo "$XDG_SESSION_ID")
BOOT=$(cat /proc/sys/kernel/random/boot_id)
{
	echo "packet_sha256sums=$(sha256sum "$PKT/SHA256SUMS" | cut -c1-64)"
	echo "launcher_session_id=$SID"
	echo "boot_id=$BOOT"
	echo "linger=$(loginctl show-user "$(id -un)" -p Linger --value)"
	echo "cpu_core_cpus=$(cat /sys/devices/cpu_core/cpus)"
	echo "uptime=$(uptime)"
	echo "who:"; who
	echo "sessions:"; loginctl list-sessions --no-legend
	echo "running user units:"; systemctl --user list-units --type=service --state=running --no-legend
	echo "load=$(cat /proc/loadavg)"
} > "$R/host_before.txt" 2>&1
LAUNCH_MS=$(date +%s%N | cut -c1-13)
echo "launch_unix_ms=$LAUNCH_MS delay_seconds=120 unit=$UNIT runtime_max_sec=$MAXSEC listener=192.168.0.5:7745" >> "$R/host_before.txt"
systemd-run --user --unit "$UNIT" --on-active=120 --timer-property=AccuracySec=1s --collect --quiet \
	-p Type=exec -p RuntimeMaxSec="$MAXSEC" -p TimeoutStopSec=30 -p KillMode=control-group \
	-p KillSignal=SIGTERM -p SendSIGKILL=yes -p FinalKillSignal=SIGKILL \
	-p WorkingDirectory="$RUNROOT" \
	-p StandardOutput="append:$RUNROOT/$R/runner_stdout.log" \
	-p StandardError="append:$RUNROOT/$R/runner_stderr.log" \
	-p "ExecStopPost=/bin/sh $PKT/adr595_completion_hook.sh $RUNROOT/$R/completion.marker 192.168.0.5 7745" \
	--setenv=ADR595_LAUNCHER_SESSION_ID="$SID" --setenv=ADR595_BOOT_ID="$BOOT" \
	--setenv=ADR595_ATTEMPT_TOKEN="$TOKEN" --setenv=ADR595_LAUNCH_UNIX_MS="$LAUNCH_MS" \
	--setenv=ADR595_DELAY_SECONDS=120 \
	-- /bin/bash "$PKT/s5_run.sh" "$MODE" "$TOKEN" "$PKT"
echo "scheduled $UNIT at $(date +%s%N | cut -c1-13); timer next $(systemctl --user show "$UNIT.timer" -p NextElapseUSecRealtime --value)" | tee -a "$R/host_before.txt"
