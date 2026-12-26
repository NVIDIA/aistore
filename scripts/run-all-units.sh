#!/bin/bash
set -euo pipefail

# stop at the first failure; pass -short=false for the full tests in each selected package
cd "$(dirname "$0")/.."
test_flags=(-short -failfast -v "$@")

run_pass() {
  local root="$1"
  local skip_prefix="${2:-}"
  local pkg

  # skip benchmarks and tests that require a running cluster
  find "$root" \( -path '*/test' -o -path './bench/micro' \) -prune -o -name '*_test.go' -exec dirname {} \; | sort -u |
    while IFS= read -r pkg; do
      if [[ -n "$skip_prefix" && "$pkg/" == "$skip_prefix/"* ]]; then
        continue
      fi
      echo "=== $pkg ==="
      go -C "$root" test "${test_flags[@]}" ".${pkg#"$root"}"
    done
}

run_pass "." "./cmd/cli"
run_pass "cmd/cli"
