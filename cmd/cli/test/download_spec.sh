#!/bin/bash
# SPDX-FileCopyrightText: Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT

set -eu

url=$1
dest=$2
tmp=$(mktemp "$dest.XXXXXX")
trap 'rm -f "$tmp"' EXIT

delay=1
while true; do
    status=$(curl -q -sS --max-time 30 -o "$tmp" -w '%{http_code}' "$url")
    if [[ $status == 200 ]]; then
        mv "$tmp" "$dest"
        exit 0
    fi
    if [[ $status != 503 || $delay -gt 16 ]]; then
        echo "HTTP $status downloading $url" >&2
        exit 1
    fi
    echo "HTTP 503 downloading $url, retrying in ${delay}s" >&2
    sleep "$delay"
    delay=$((delay * 2))
done
