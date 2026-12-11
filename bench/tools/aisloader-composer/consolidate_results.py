#
# SPDX-FileCopyrightText: Copyright (c) 2023-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# SPDX-License-Identifier: MIT
#
"""
Python script designed to analyze and amalgamate the data from
AIS Loader-generated files into a cohesive report

Example Usage:
python consolidate_results.py output/mixed/ais-bench-1MiB auto
python consolidate_results.py output/get_batch/ais-bench-1MiB/16 get_batch
python consolidate_results.py output/get/ais-bench-1MiB
python consolidate_results.py output/put/ais-bench-1MiB put
"""

import os
import json
import sys

# Specify the folder where your files are located
if len(sys.argv) not in [2, 3]:
    print("Usage: python consolidate_results.py <folder_path> [operation_type]")
    print(
        "  operation_type: auto, get, put, put_multipart, or get_batch (default: get)"
    )
    sys.exit(1)

FOLDER_PATH = sys.argv[1]
OPERATION = sys.argv[2] if len(sys.argv) == 3 else "get"

if OPERATION not in ["auto", "get", "put", "put_multipart", "get_batch"]:
    print(
        f"Error: Invalid operation type '{OPERATION}'. "
        "Must be 'auto', 'get', 'put', 'put_multipart', or 'get_batch'"
    )
    sys.exit(1)

STATS_BY_OP = {}


def nanoseconds_to_milliseconds(ns):
    """Convert nanoseconds to milliseconds."""
    return int(ns) / 1_000_000


def format_bytes(value):
    """Format a byte count using binary units."""
    for unit in ("B", "KiB", "MiB", "GiB"):
        if round(value, 3) < 1024:
            return f"{int(value)} B" if unit == "B" else f"{value:.3f} {unit}"
        value /= 1024
    return f"{value:.3f} TiB"


# List files in the folder
if not os.path.exists(FOLDER_PATH):
    print(f"Error: Folder '{FOLDER_PATH}' does not exist!")
    sys.exit(1)

file_list = sorted(
    f for f in os.listdir(FOLDER_PATH) if not f.startswith(".") and f.endswith(".json")
)

if not file_list:
    print(f"Error: No JSON files found in '{FOLDER_PATH}'")
    sys.exit(1)

print(f"Processing {len(file_list)} files from '{FOLDER_PATH}'")
print(f"Operation type: {OPERATION}")
print("-" * 80)

# Process each file
for file_name in file_list:
    file_path = os.path.join(FOLDER_PATH, file_name)

    try:
        # Read and parse JSON file
        with open(file_path, "r", encoding="utf-8") as current_file:
            data = json.load(current_file)

        last_entry = data[-1]

        if OPERATION == "auto":
            ops = list(last_entry.keys())
        else:
            if OPERATION not in last_entry:
                print(
                    f"Warning: Operation '{OPERATION}' not found in {file_name}, skipping..."
                )
                continue
            ops = [OPERATION]

        for op_name in ops:
            op_data = last_entry[op_name]

            # Extract metrics
            count = int(op_data.get("count", 0))
            bytes_transferred = int(op_data.get("bytes", 0))
            errors = int(op_data.get("errors", 0))
            avg_latency_ns = int(op_data.get("latency", 0))
            min_latency_ns = int(op_data.get("min_latency", 0))
            max_latency_ns = int(op_data.get("max_latency", 0))
            throughput_bps = int(op_data.get("throughput", 0))

            # Skip if no operations or errors were recorded
            if count == 0 and errors == 0:
                if OPERATION != "auto":
                    print(f"Warning: No operations in {file_name}, skipping...")
                continue

            totals = STATS_BY_OP.setdefault(
                op_name,
                {
                    "min_latency": float("inf"),
                    "max_latency": 0,
                    "sum_avg_latency": 0,
                    "sum_throughput": 0,
                    "sum_errors": 0,
                    "sum_count": 0,
                    "sum_bytes": 0,
                    "file_count": 0,
                    "latency_count": 0,
                    "lines": [],
                },
            )

            # Aggregate metrics
            if count > 0:
                totals["min_latency"] = min(
                    totals["min_latency"], nanoseconds_to_milliseconds(min_latency_ns)
                )
                totals["max_latency"] = max(
                    totals["max_latency"], nanoseconds_to_milliseconds(max_latency_ns)
                )
                totals["sum_avg_latency"] += nanoseconds_to_milliseconds(avg_latency_ns)
                totals["latency_count"] += 1

            totals["sum_throughput"] += throughput_bps
            totals["sum_errors"] += errors
            totals["sum_count"] += count
            totals["sum_bytes"] += bytes_transferred
            totals["file_count"] += 1

            line = f"✓ {file_name}: {count:,} ops, {format_bytes(throughput_bps)}/s, {errors} errors"
            if OPERATION == "auto":
                totals["lines"].append(line)
            else:
                print(line)

    except json.JSONDecodeError as e:
        print(f"Error: Failed to parse JSON in {file_name}: {e}")
        sys.exit(1)
    except Exception as e:
        print(f"Error processing {file_name}: {e}")
        sys.exit(1)

# Every final JSON file had valid data, but no operations were recorded.
if not STATS_BY_OP:
    print(f"Error: No results for operation type '{OPERATION}'.")
    sys.exit(1)

for op_name, totals in STATS_BY_OP.items():
    if OPERATION == "auto":
        print(f"\nOperation: {op_name}")
        print("-" * 80)
        for line in totals["lines"]:
            print(line)

    # Calculate averages
    avg_throughput = totals["sum_throughput"] / totals["file_count"]
    if totals["latency_count"] > 0:
        min_lat = f"{totals['min_latency']:.3f} ms"
        avg_lat = f"{totals['sum_avg_latency'] / totals['latency_count']:.3f} ms"
        max_lat = f"{totals['max_latency']:.3f} ms"
    else:
        min_lat = avg_lat = max_lat = "N/A"

    # Print the consolidated results
    header = (
        f"CONSOLIDATED RESULTS ({op_name})"
        if OPERATION == "auto"
        else "CONSOLIDATED RESULTS"
    )
    print("\n" + "=" * 80)
    print(header)
    print("=" * 80)
    print(f"Files Processed:                 {totals['file_count']}")
    print(f"Total Operations:                {totals['sum_count']:,}")
    print(f"Total Data Transferred:          {format_bytes(totals['sum_bytes'])}")
    print(f"Minimum Latency:                 {min_lat}")
    print(f"Average of Average Latencies:    {avg_lat}")
    print(f"Maximum Latency:                 {max_lat}")
    print(f"Average Throughput:              {format_bytes(avg_throughput)}/s")
    print(
        f"Summation of all Throughputs:    {format_bytes(totals['sum_throughput'])}/s"
    )
    print(f"Total Errors:                    {totals['sum_errors']}")
    print("=" * 80)
