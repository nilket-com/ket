#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# ADR 0164: the lane carries its own environment. Nothing below may depend on
# the operator's shell profile, runner script, or Git configuration.

# The supervisor's shutdown tests drive /bin/sh fixtures with SIGINT. A
# non-interactive shell sets SIGINT and SIGQUIT to ignored for every `&` job,
# and an ignored-on-entry signal cannot be trapped by any child shell. bash
# cannot reset a disposition it inherited ignored, so re-execute through perl,
# which can, exactly once.
signal_ignored() {
	local mask
	mask="$(awk '/^SigIgn:/ { print $2 }' /proc/self/status 2>/dev/null || true)"
	[[ -n "$mask" ]] || return 1
	# SIGINT is signal 2 (bit 1), SIGQUIT is signal 3 (bit 2).
	(( (16#$mask & 0x6) != 0 ))
}
if signal_ignored; then
	if [[ "${NILKET_CHECK_SIGNALS_RESET:-0}" == "1" ]]; then
		echo "ci/nilket-check.sh: SIGINT/SIGQUIT are still ignored after reset; refusing" >&2
		exit 2
	fi
	command -v perl >/dev/null || {
		echo "ci/nilket-check.sh: SIGINT/SIGQUIT are ignored and perl is unavailable to reset them" >&2
		exit 2
	}
	export NILKET_CHECK_SIGNALS_RESET=1
	exec perl -e '$SIG{INT} = "DEFAULT"; $SIG{QUIT} = "DEFAULT"; exec @ARGV or die "exec: $!"' \
		-- bash "${BASH_SOURCE[0]}" "$@"
fi

# The debug test profile overflows the default thread stack in the binder and
# planner tests. This is the value nilket/scripts/cargo-cgroup uses.
export RUST_MIN_STACK="${RUST_MIN_STACK:-67108864}"

# The in-process tests share one descriptor table. A user unit can inherit a
# soft limit of 1024 even when its hard limit allows the full workload.
nofile_hard=$(ulimit -Hn)
if ! ulimit -Sn "$nofile_hard"; then
	echo "ci/nilket-check.sh: cannot raise the open-file soft limit to $nofile_hard" >&2
	exit 2
fi
nofile_seen=$(bash -c 'ulimit -Sn')
if [[ "$nofile_seen" != "$nofile_hard" ]]; then
	echo "ci/nilket-check.sh: child open-file soft limit is $nofile_seen, expected $nofile_hard" >&2
	exit 2
fi
printf '==> nilket: open files soft=%s hard=%s\n' "$nofile_seen" "$nofile_hard"

# Temporary-repository tests must not see the operator's Git configuration:
# signing, hooks, templates, and default-branch settings all change what a
# `git commit` in a fixture does. Identity is fixed so commits are possible
# on a machine with none configured.
GIT_ISOLATION_DIR="$(mktemp -d)"
trap 'rm -rf "$GIT_ISOLATION_DIR"' EXIT
: > "$GIT_ISOLATION_DIR/gitconfig"
export GIT_CONFIG_GLOBAL="$GIT_ISOLATION_DIR/gitconfig"
export GIT_CONFIG_NOSYSTEM=1
export GIT_AUTHOR_NAME="nilket-check" GIT_AUTHOR_EMAIL="nilket-check@example.invalid"
export GIT_COMMITTER_NAME="nilket-check" GIT_COMMITTER_EMAIL="nilket-check@example.invalid"

cd "$ROOT_DIR/nilket"

run() {
	printf '\n==> nilket: %s\n' "$*"
	"$@"
}

run cargo fmt --check
run cargo check --workspace --all-targets
# ADR 0769 (ADR 0748 S4-C): toron-core, nilket-primitives and the embedding host check depend on no
# adapter, Wendelon or network crate. The trees are kept under target/core-dependency-guard.
run scripts/core-dependency-guard.sh
# Tests run concurrently (nilket/plans/ops/test_parallelism.md). A fixture that
# races another for process-global state is a defect candidate to isolate, not
# a reason to run the workspace on one test thread.
#
# This lane calls cargo directly rather than nilket/scripts/cargo-cgroup on
# purpose: it is the portable product gate (ADR 0164, "the lane carries its own
# environment") and must run on hosts without a user systemd manager or
# containerd, where cargo-cgroup refuses to start (exit 70). Local runs on slim
# and bigfoot go through cargo-cgroup; libtest's default here is one test thread
# per available CPU.
run cargo test --workspace --no-fail-fast
