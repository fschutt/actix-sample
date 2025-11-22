#!/bin/bash

# ==============================================================================
# Virtual Machine Allocation Service - Benchmark Script
# ==============================================================================
# This script uses 'wrk' to test the latency and throughput of the Rust service.
# It simulates a mixed workload of buying, selling, and checking allocations.
#
# Requirements:
#   - 'wrk' must be installed. (e.g., `brew install wrk` or `sudo apt-get install wrk`)
#   - The Rust server must be running, preferably in release mode (`cargo run --release`).
# ==============================================================================

# --- Configuration ---
HOST="http://127.0.0.1:8080"
DURATION="30s"      # How long to run the test (e.g., 30s, 2m, 1h).
THREADS=8           # Number of CPU threads to use for generating load.
CONNECTIONS=200     # Total number of concurrent connections to keep open.

# Check if wrk is installed
if ! command -v wrk &> /dev/null
then
    echo "Error: 'wrk' is not installed. Please install it to continue."
    echo "OSX: brew install wrk"
    echo "Ubuntu/Debian: sudo apt-get install wrk"
    exit 1
fi

# Check if the Lua script exists
if [ ! -f "scripts/work.lua" ]; then
    echo "Error: scripts/work.lua not found."
    echo "Please create the Lua script in the same directory as this benchmark script."
    exit 1
fi

echo "--- Starting Performance Benchmark ---"
echo "Target:      $HOST"
echo "Duration:    $DURATION"
echo "Threads:     $THREADS"
echo "Connections: $CONNECTIONS"
echo "--------------------------------------"
echo ""

# Run the benchmark with the Lua script
# -t: Number of threads
# -c: Number of connections
# -d: Duration of the test
# -s: Path to the Lua script
# --latency: Print detailed latency statistics
wrk -t"$THREADS" -c"$CONNECTIONS" -d"$DURATION" -s"scripts/work.lua" "$HOST" --latency

echo ""
echo "--- Benchmark Complete ---"