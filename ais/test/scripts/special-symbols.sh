#!/bin/bash
#
## Prerequisites: ###############################################################################
# - running aistore cluster (AIS_ENDPOINT optional if non-default)
# - ais (CLI) built from the branch under test
#
## What this script tests:
# - object names with special symbols are always preserved - no need to use any special option
# - the only exception: names that appear to be URL-encoded, e.g. "a%2Fb" (preserved with '--literal-objname')
#
## Example:
#  $ special-symbols.sh
#  $ special-symbols.sh --bucket ais://mytestbucket
#  $ special-symbols.sh --keep
#################################################################################################

set -euo pipefail

if ! command -v ais >/dev/null 2>&1; then
  echo "Error: ais (CLI) not installed/in PATH" >&2
  exit 1
fi

# Defaults
bucket="ais://special-symbols-$RANDOM-$RANDOM"
keep=false

while (( "$#" )); do
  case "${1}" in
    --bucket) bucket=$2; shift 2;;
    --keep) keep=true; shift;;
    *) echo "fatal: unknown argument '${1}'" >&2; exit 1;;
  esac
done

[[ "$bucket" == ais://* ]] || { echo "Error: expecting ais:// bucket, got: $bucket" >&2; exit 1; }
[[ "$bucket" != *"@remais"* ]] || { echo "Error: this script expects local AIS bucket (no @remais): $bucket" >&2; exit 1; }

dst="$bucket-dst-$RANDOM-$RANDOM"

# delete only those buckets that were created by this run
bucket_created=false
dst_created=false

tmp="$(mktemp -d)"
FILE="$tmp/file"

cleanup() {
  rc=$?
  rm -rf "$tmp"
  if [[ "$keep" == "false" ]]; then
    [[ "$bucket_created" == "false" ]] || ais rmb "$bucket" --yes >/dev/null 2>&1 || true
    [[ "$dst_created" == "false" ]] || ais rmb "$dst" --yes >/dev/null 2>&1 || true
  fi
  exit $rc
}
trap cleanup EXIT

echo "hello world" > "$FILE"

echo "=== using bucket: $bucket ==="
ais create "$bucket" >/dev/null
bucket_created=true

# always preserved
names=(
  "x/y/z?u=v#frag"
  "hi#5ahs"
  "a b"
  "100%"
  "a+b"
  "a/b%2Fc#d"
)
# appear to be URL-encoded
encoded=(
  "a/b%2Fc/d"
  "p%252Fq"
  "hi%5ahs"
)
# same, when used without '--literal-objname'
decoded=(
  "a/b/c/d"
  "p%2Fq"
  "hiZhs"
)
objs=("${names[@]}" "${encoded[@]}")

list() {
  ais ls "$1" --name-only --no-headers --no-footers | sed 's/[[:space:]]*$//' | sort
}
# usage: expect BUCKET NAME...
expect() {
  local b=$1; shift
  printf '%s\n' "$@" | sort > "$FILE.want"
  list "$b" > "$FILE.have"
  diff "$FILE.want" "$FILE.have" || { echo "FAIL: unexpected names in $b (see diff above)" >&2; exit 1; }
}
fail() {
  echo "FAIL: $*" >&2; exit 1
}

echo
echo "-- put, get, and show"
for obj in "${names[@]}"; do
  echo "$obj"
  ais put "$FILE" "$bucket/$obj" >/dev/null || fail "put $obj"
  ais get "$bucket/$obj" - 2>/dev/null | diff - "$FILE" || fail "get $obj"
  ais show object "$bucket/$obj" >/dev/null || fail "show $obj"
done
expect "$bucket" "${names[@]}"

echo
echo "-- URL-encoded names: used as is, with a warning"
for i in "${!encoded[@]}"; do
  echo "${encoded[$i]} => ${decoded[$i]}"
  out="$(ais put "$FILE" "$bucket/${encoded[$i]}" 2>&1)" || fail "put ${encoded[$i]}"
  [[ "$out" == *"URL-encoded"* ]] || fail "expecting warning, got: $out"
done
expect "$bucket" "${names[@]}" "${decoded[@]}"

echo
echo "-- URL-encoded names: literally (with --literal-objname)"
for obj in "${encoded[@]}"; do
  echo "$obj"
  ais put "$FILE" "$bucket/$obj" --literal-objname >/dev/null || fail "put $obj"
  ais get "$bucket/$obj" /dev/null --literal-objname >/dev/null || fail "get $obj"
done
expect "$bucket" "${names[@]}" "${decoded[@]}" "${encoded[@]}"

echo
echo "-- rename"
ais object mv "$bucket/hi#5ahs" "ren#1?x" >/dev/null || fail "rename"
ais object mv "$bucket/ren#1?x" "hi#5ahs" >/dev/null || fail "rename back"
expect "$bucket" "${names[@]}" "${decoded[@]}" "${encoded[@]}"

# copy to multiple names, to have some of the destinations on other targets (target => target PUT)
echo
echo "-- copy: destination names with special symbols"
ais create "$dst" >/dev/null
dst_created=true
ais put "$FILE" "$bucket/src" >/dev/null
for obj in "${objs[@]}"; do
  for i in {1..8}; do
    ais object cp "$bucket/src" "$dst/$i/$obj" >/dev/null || { echo "FAIL: copy => $dst/$i/$obj" >&2; exit 1; }
    echo "$i/$obj"
  done
done | sort > "$FILE.want"
list "$dst" > "$FILE.have"
diff "$FILE.want" "$FILE.have" || { echo "FAIL: wrong or missing destination names (see diff above)" >&2; exit 1; }

echo
echo "-- copy: source names with special symbols"
for obj in "${objs[@]}"; do
  ais cp "$bucket/$obj" "$dst" --literal-objname --wait >/dev/null || { echo "FAIL: copy $bucket/$obj" >&2; exit 1; }
  ais get "$dst/$obj" /dev/null --literal-objname >/dev/null || { echo "FAIL: get $dst/$obj" >&2; exit 1; }
done

echo
echo "-- remove"
for obj in "${names[@]}"; do
  ais rmo "$bucket/$obj" --wait >/dev/null || fail "remove $obj"
done
ais rmo "$bucket/src" >/dev/null
expect "$bucket" "${decoded[@]}" "${encoded[@]}"
echo "-- local and listed names are literal, even when both spellings exist"
mkdir -p "$tmp/in/a" "$tmp/out"
echo decoded > "$tmp/in/a/b"
echo literal > "$tmp/in/a%2Fb"
(
  cd "$tmp/in"
  ais put a%2Fb "$bucket" >/dev/null
  ais get "$bucket/a%2Fb" - --literal-objname | cmp - a%2Fb
  ais put . "$bucket/p%2Fq/" --recursive --yes >/dev/null
  ais put a%2Fb "$bucket/p%2Fr%2F" >/dev/null # same as "p/r/"
  ais get "$bucket/p/r/a%2Fb" - --literal-objname | cmp - a%2Fb
)
ais get "$bucket/p/q/a/b" - | cmp - "$tmp/in/a/b"
ais get "$bucket" "$tmp/out" --prefix 'p/q/a%2F' --mpd --yes >/dev/null
cmp "$tmp/out/a%2Fb" "$tmp/in/a%2Fb"

echo "-- copy defaults to the resolved source name"
# (not using "a/b" - may conflict with virtual directory "a/b/" created above)
ais put "$tmp/in/a/b" "$bucket/e/f" >/dev/null
ais put "$tmp/in/a%2Fb" "$bucket/e%2Ff" --literal-objname >/dev/null
ais cp "$bucket/e%2Ff" "$dst" --literal-objname >/dev/null
ais cp "$bucket/e%2Ff" "$dst" >/dev/null
ais get "$dst/e/f" - | cmp - "$tmp/in/a/b"
ais get "$dst/e%2Ff" - --literal-objname | cmp - "$tmp/in/a%2Fb"

echo "-- generate shards: template is resolved once"
ais archive gen-shards "$bucket/g/sh%20{1..2}.tar" --fcount 1 --fsize 1 >/dev/null 2>&1 || fail "gen-shards (URL-encoded)"
ais archive gen-shards "$bucket/g/sh%20{1..2}.tar" --fcount 1 --fsize 1 --literal-objname >/dev/null || fail "gen-shards (literal)"
ais archive gen-shards "$bucket/g/sh#{1..2}.tar" --fcount 1 --fsize 1 >/dev/null || fail "gen-shards (special symbols)"
printf '%s\n' "g/sh "{1..2}.tar "g/sh%20"{1..2}.tar "g/sh#"{1..2}.tar | sort > "$FILE.want"
ais ls "$bucket" --prefix g/ --name-only --no-headers --no-footers | sed 's/[[:space:]]*$//' | sort > "$FILE.have"
diff "$FILE.want" "$FILE.have" || fail "unexpected shard names (see diff above)"
ais get "$bucket/g/sh%201.tar" /dev/null >/dev/null 2>&1 || fail "get g/sh%201.tar"

ais rmo "$bucket" --all --yes >/dev/null || fail "remove all"
[[ -z "$(list "$bucket" | grep -v "No objects" || true)" ]] || fail "$bucket is not empty"

echo "PASS"
