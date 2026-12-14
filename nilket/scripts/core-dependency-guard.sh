#!/usr/bin/env bash
# ADR 0769 (ADR 0748 S4-C "The dependency proof", ADR 0749 "The denylist"). For toron-core,
# nilket-primitives and toron-core-host-check, under the default features, --no-default-features and
# --all-features, the deduplicated normal-dependency tree on the product target starts at the package
# and holds no denied crate. The nine trees are kept in OUT_DIR (argument 1, default
# target/core-dependency-guard) for the receipt. Locked and offline; each tree is bounded.
set -euo pipefail

NILKET_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${1:-$NILKET_DIR/target/core-dependency-guard}"
TARGET=x86_64-unknown-linux-gnu
# A tree here is tens of kilobytes; a larger one fails rather than fills the disk.
MAX_BYTES=1048576

# ADR 0748: no adapter, Wendelon or network crate, and no toron package but core's own two.
CORE_DENIED=(toron wendelon wendelon-client toron-client quinn rustls rcgen tls-pki observability)
CORE_TORON_ALLOWED=(toron-core toron-query-id)
# ADR 0749: the shared crate's list is stricter: no toron package at all, nor key-guard or aws-lc-rs.
PRIMITIVES_DENIED=(wendelon wendelon-client quinn rustls rcgen tls-pki observability key-guard aws-lc-rs)

# denied PACKAGE CRATE: whether CRATE may not appear below PACKAGE's root.
denied() {
	local package=$1 crate=$2 name
	if [[ $package == nilket-primitives ]]; then
		[[ $crate == toron || $crate == toron-* ]] && return 0
		for name in "${PRIMITIVES_DENIED[@]}"; do
			[[ $crate == "$name" ]] && return 0
		done
		return 1
	fi
	for name in "${CORE_DENIED[@]}"; do
		[[ $crate == "$name" ]] && return 0
	done
	if [[ $crate == toron-* ]]; then
		for name in "${CORE_TORON_ALLOWED[@]}"; do
			[[ $crate == "$name" ]] && return 1
		done
		return 0
	fi
	return 1
}

mkdir -p "$OUT_DIR"
cd "$NILKET_DIR"
failures=0
fail() {
	echo "core-dependency-guard: $*" >&2
	failures=$((failures + 1))
}
for package in toron-core nilket-primitives toron-core-host-check; do
	for features in default no-default-features all-features; do
		args=()
		[[ $features == default ]] || args=("--$features")
		out="$OUT_DIR/$package.$features.txt"
		set +e
		cargo tree --locked --offline -p "$package" -e normal --target "$TARGET" --prefix none \
			"${args[@]}" 2> "$out.stderr" | head -c "$((MAX_BYTES + 1))" > "$out"
		status=("${PIPESTATUS[@]}")
		set -e
		if (($(wc -c < "$out") > MAX_BYTES)); then
			fail "$package $features: tree exceeds $MAX_BYTES bytes"
			continue
		fi
		if ((status[0] != 0 || status[1] != 0)); then
			fail "$package $features: cargo tree exited ${status[0]}: $(head -c 2000 "$out.stderr")"
			continue
		fi
		mapfile -t lines < "$out"
		if ((${#lines[@]} == 0)); then
			fail "$package $features: empty tree"
			continue
		fi
		root=${lines[0]%% *}
		if [[ $root != "$package" ]]; then
			fail "$package $features: tree starts at '$root'"
			continue
		fi
		for line in "${lines[@]:1}"; do
			crate=${line%% *}
			if denied "$package" "$crate"; then
				fail "$package $features: denied crate $crate ($line)"
			fi
		done
		printf 'core-dependency-guard: %s %s: %d lines, no denied crate\n' "$package" "$features" "${#lines[@]}"
	done
done
if ((failures != 0)); then
	echo "core-dependency-guard: $failures failure(s); trees in $OUT_DIR" >&2
	exit 1
fi
echo "core-dependency-guard: passed; trees in $OUT_DIR"
