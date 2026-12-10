#!/usr/bin/env bash
set -euo pipefail

samples="${1:-${PBC_FUZZ_SAMPLES:-1000000}}"
test_name=pbc_surface_survives_weekly_fuzz_ladder

echo "Running PBC fuzz ladder with ${samples} samples"
# The ladder test lives in nilket-primitives with the PBC interpreter. A bare
# name with --exact selects no test and exits 0, so the run names the test's one
# full ID from the listing and must report that test passed.
listing=$(cargo test -p nilket-primitives --lib -- --ignored --list)
mapfile -t ids < <(printf '%s\n' "${listing}" | sed -n "s/^\(.*::${test_name}\): test\$/\1/p")
if (( ${#ids[@]} != 1 )); then
  echo "expected exactly one ${test_name} in nilket-primitives, found ${#ids[@]}" >&2
  exit 1
fi
log=$(mktemp)
trap 'rm -f "${log}"' EXIT
# Only the test harness's standard output is kept; the test's progress goes to
# standard error and stays out of the result lines.
PBC_FUZZ_SAMPLES="${samples}" \
  cargo test -p nilket-primitives --lib -- --ignored --exact "${ids[0]}" --nocapture | tee "${log}"
if ! grep -qx "test ${ids[0]} ... ok" "${log}"; then
  echo "${ids[0]} did not report ok" >&2
  exit 1
fi
if ! grep -q '^test result: ok\. 1 passed; 0 failed; ' "${log}"; then
  echo "the ladder run did not report exactly 1 passed" >&2
  exit 1
fi
