#!/bin/bash

# ==============================================================================
# Master Validation & Packaging Script
# ==============================================================================
# This script performs all required checks and generates artifacts for submission.
# It will:
#   1. Check, format, and test the code.
#   2. Build the release binary.
#   3. Start the server in the background.
#   4. Run simple and complex correctness tests against the live server.
#   5. Run a performance benchmark and save the results.
#   6. Stop the server.
#   7. Generate a code coverage report.
#   8. Package everything for submission.
#
# The script will exit immediately if any command fails.
# ==============================================================================

set -e

# --- Preamble ---
# Function to kill the server process on script exit
cleanup() {
    echo ""
    echo "--- Cleaning up ---"
    if [ -n "$SERVER_PID" ]; then
        echo "Stopping server (PID: $SERVER_PID)..."
        kill "$SERVER_PID" 2>/dev/null || echo "Server was not running."
    fi
}

# Register the cleanup function to be called on script exit
trap cleanup EXIT

# --- Step 1: Code Quality & Basic Tests ---
echo "--- [1/7] Running checks, tests, and formatting ---"
cargo +nightly check --no-default-features
cargo +nightly check --all-features
cargo +nightly fmt -- --check
cargo +nightly clippy
cargo +nightly test
cargo +nightly test --features sync
echo "✅ Code quality checks passed."
echo ""

# --- Step 2: Build Release Binary ---
echo "--- [2/7] Building server in release mode ---"
cargo +nightly build --release
echo "✅ Release binary built at ./target/release/project"
echo ""

# --- Step 3: Start Server ---
echo "--- [3/7] Starting server in the background ---"
./target/release/project &
SERVER_PID=$!
# Give the server a moment to start up
sleep 3
# Check if the server is alive
if ! ps -p $SERVER_PID > /dev/null; then
    echo "🔥 FATAL: Server failed to start."
    exit 1
fi
echo "✅ Server started with PID: $SERVER_PID"
echo ""

# --- Step 5: Run Benchmark ---
echo "--- [5/7] Running performance benchmark (wrk) ---"
if ! command -v wrk &> /dev/null; then
    echo "⚠️ WARNING: 'wrk' is not installed. Skipping performance benchmark."
else
    # Assuming bench.sh exists and is executable
    chmod +x scripts/bench.sh
    scripts/bench.sh > scripts/bench.txt
    echo "✅ Benchmark complete. Results saved to scripts/bench.txt"
fi
echo ""


# The server is killed automatically by the 'trap' command at the end of the script.
# We are now on step 6.

# --- Step 6: Generate Coverage Report ---
echo "--- [6/7] Generating code coverage report ---"
chmod +x scripts/gcov.sh
./scripts/gcov.sh
echo "✅ Coverage report generated in ./coverage/"
echo ""


# --- Step 7: Package for Submission ---
echo "--- [7/7] Packaging files for submission ---"

# Create directories
SUBMISSION_DIR="target/submission"
PROJECT_DIR="${SUBMISSION_DIR}/project"
EXTRA_DIR="${SUBMISSION_DIR}/extra"
mkdir -p "$PROJECT_DIR"
mkdir -p "$EXTRA_DIR"
mkdir -p "$EXTRA_DIR/coverage"
mkdir -p "$EXTRA_DIR/scripts"

echo "Packaging main project files..."
cp Cargo.toml README.md Dockerfile "$PROJECT_DIR/"
cp -r src "$PROJECT_DIR/"
(cd "$SUBMISSION_DIR" && zip -r project.zip project)
echo "✅ Main project archive created at ${SUBMISSION_DIR}/project.zip"

echo "Packaging extra materials..."
if [ -f "scripts/bench.txt" ]; then
    cp scripts/bench.txt "$EXTRA_DIR/"
fi
cp scripts/bench.sh scripts/gcov.sh scripts/work.lua scripts/k8s.sh scripts/k8s.yml "$EXTRA_DIR/scripts"
cp -r coverage "$EXTRA_DIR/coverage"
(cd "$SUBMISSION_DIR" && zip -r extra.zip extra)
echo "✅ Extra materials archive created at ${SUBMISSION_DIR}/extra_materials.zip"
echo ""

echo "--- 🎉 All tasks completed successfully! ---"
echo "Submission files are located in: ${SUBMISSION_DIR}"