#!/bin/bash

# generate_coverage.sh
# A script to install dependencies, run tests with coverage,
# and generate an HTML report for a Rust project on macOS.
# This script is intended to be run from the project's root directory.

set -e # Exit immediately if a command exits with a non-zero status.

echo "--- Checking prerequisites ---"
if ! command -v brew &> /dev/null; then
    echo "Homebrew not found. Please install it from https://brew.sh/"
    exit 1
fi

if ! command -v rustc &> /dev/null; then
    echo "Rust not found. Please install it from https://rustup.rs/"
    exit 1
fi

echo "--- Installing/Updating coverage tools ---"
# grcov is a tool to collect and aggregate coverage data.
if ! command -v grcov &> /dev/null; then
    echo "grcov not found. Installing..."
    cargo install grcov
else
    echo "grcov is already installed."
fi

# llvm-tools-preview component is needed for llvm-profdata and llvm-cov
if ! rustup component list | grep -q 'llvm-tools-preview.*(installed)'; then
    echo "Installing rustup component 'llvm-tools-preview'..."
    rustup component add llvm-tools-preview
else
    echo "'llvm-tools-preview' component is already installed."
fi


echo "--- Cleaning up old coverage data ---"
# Remove previous build and coverage artifacts to ensure a clean run.
PROFRAW_DIR="./profraw"
cargo clean
rm -rf ./coverage/ "${PROFRAW_DIR}"
# Create a fresh directory for the raw profile data
mkdir -p "${PROFRAW_DIR}"


echo "--- Running tests with coverage enabled ---"

# Set Rust flags to instrument the code for source-based coverage.
# This is the modern, recommended way to generate coverage data.
export CARGO_INCREMENTAL=0
export RUSTFLAGS="-C instrument-coverage"
# The LLVM profiler runtime is needed for coverage.
# This now points to the dedicated profraw directory.
export LLVM_PROFILE_FILE="${PROFRAW_DIR}/project-%p-%m.profraw"


# Run tests. This will produce .profraw files in the ./profraw/ directory.
RUST_TEST_THREADS=1 cargo +nightly test --features=coverage,sync -- --nocapture --show-output
RUST_TEST_THREADS=1 cargo +nightly test --features=coverage -- --nocapture --show-output

echo "--- Generating coverage report ---"

# The directory where the HTML report will be created.
COVERAGE_DIR="./coverage"

# Run grcov.
# It now reads the raw profile data from the ./profraw/ directory,
# finds the binary, the source files, and then generates an
# HTML report in the specified output directory.
grcov "${PROFRAW_DIR}" \
    --binary-path ./target/debug/ \
    -s . \
    -t html \
    --branch \
    --ignore-not-existing \
    --ignore "/*" \
    --ignore "target/*" \
    -o "${COVERAGE_DIR}"

echo "--- Coverage report generated in ${COVERAGE_DIR} ---"

# Open the report in the default browser on macOS.
if [ -f "${COVERAGE_DIR}/index.html" ]; then
    echo "Done. Open ${COVERAGE_DIR}/index.html for browsing the report"
else
    echo "Error: Could not find generated report at ${COVERAGE_DIR}/index.html"
    exit 1
fi

echo "--- Done ---"