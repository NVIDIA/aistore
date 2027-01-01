#!/bin/bash
#
## Prerequisites: ###############################################################################
# - running aistore cluster (AIS_ENDPOINT optional if non-default)
# - ais (CLI)
#
## What this script tests:
# 'ais ls --prefix P' lists all object names that start with P, including the case when P is also
# a virtual directory, e.g.: prefix "ab" and objects "ab-1", "ab-2", "ab/x1"
#
## Example:
#  $ ls-prefix.sh
#  $ ls-prefix.sh --bucket ais://mytestbucket --num 100
#  $ ls-prefix.sh --keep
#################################################################################################

set -euo pipefail

if ! command -v ais >/dev/null 2>&1; then
  echo "Error: ais (CLI) not installed/in PATH" >&2
  exit 1
fi

# Defaults
bucket="ais://ls-prefix-$RANDOM-$RANDOM"
num=40    # number of objects next to the virtual directory; more than one per mountpath
keep=false

while (( "$#" )); do
  case "${1}" in
    --bucket) bucket=$2; shift 2;;
    --num) num=$2; shift 2;;
    --keep) keep=true; shift;;
    *) echo "fatal: unknown argument '${1}'" >&2; exit 1;;
  esac
done

[[ "$bucket" == ais://* ]] || { echo "Error: expecting ais:// bucket, got: $bucket" >&2; exit 1; }

tmp="$(mktemp -d)"

# delete only the bucket that was created by this run
bucket_created=false

cleanup() {
  rc=$?
  rm -rf "$tmp"
  if [[ "$keep" == "false" ]]; then
    [[ "$bucket_created" == "false" ]] || ais rmb "$bucket" --yes >/dev/null 2>&1 || true
  fi
  exit $rc
}
trap cleanup EXIT

echo "hello world" > "$tmp/file"
: > "$tmp/names"
failed=0

put() {
  ais put "$tmp/file" "$bucket/$1" >/dev/null
  echo "$1" >> "$tmp/names"
}

# compare listed names with those that were PUT
check() {
  local prefix=$1
  grep -- "^$prefix" "$tmp/names" | LC_ALL=C sort > "$tmp/want"
  ais ls "$bucket" --prefix "$prefix" --name-only --no-headers --no-footers | sed 's/[[:space:]]*$//' | LC_ALL=C sort > "$tmp/have"
  local want have
  want=$(wc -l < "$tmp/want")
  have=$(wc -l < "$tmp/have")
  if cmp -s "$tmp/want" "$tmp/have"; then
    echo "   ok:   --prefix '$prefix': $have"
    return
  fi
  echo "   FAIL: --prefix '$prefix': listed $have, expected $want; missing (up to 5):"
  LC_ALL=C comm -23 "$tmp/want" "$tmp/have" | head -5 | sed 's/^/         /'
  failed=$((failed+1))
}

echo "=== using bucket: $bucket ==="
ais create "$bucket" >/dev/null
bucket_created=true

for dir in "" "p/q/"; do
  echo "1. PUT $num objects ${dir}ab-*"
  for i in $(seq "$num"); do
    put "${dir}ab-$i"
  done
  check "${dir}ab"

  echo "2. add objects to the virtual directory ${dir}ab/"
  for i in 1 2 3; do
    put "${dir}ab/x$i"
    check "${dir}ab"
  done

  echo "3. other prefixes"
  check "${dir}ab/"
  check "${dir}ab-"
  check "${dir}a"
done

if (( failed > 0 )); then
  echo "FAIL: $failed listing(s) with missing or unexpected names" >&2
  exit 1
fi
echo "PASS"
