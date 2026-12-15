#!/bin/bash
# Fast local test suite for pat2vec
#
# This script runs a lightweight, fast-running test suite that focuses on:
# - Core database backend functionality
# - Get method verification (the main user use case)
# - Utility functions without external dependencies
#
# Requirements:
#   - Python 3.10+
#   - pytest installed (pip install pytest)
#   - No Docker required
#
# Usage:
#   ./scripts/test-fast.sh
#   or simply: make test-fast
#
# To add new tests to the fast suite:
#   1. Create a test file in pat2vec/tests/ named test_fast_*.py
#   2. Mark functions with @pytest.mark.fast decorator
#   3. Ensure tests use only local dependencies (no Docker/Elasticsearch)

set -e

echo "Starting fast local test suite..."
echo "================================"

# Use the project's virtual environment Python for pytest execution
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

if [ -f "$PROJECT_ROOT/pat2vec_env_0/bin/python" ]; then
    PYTHON_CMD="$PROJECT_ROOT/pat2vec_env_0/bin/python"
elif command -v python &> /dev/null; then
    PYTHON_CMD="python"
else
    echo "Error: Could not find Python. Please ensure Python 3.10+ is installed."
    exit 1
fi

echo "Using Python: $PYTHON_CMD"

# Run pytest with the fast marker and quiet output for rapid feedback
# Exclude integration tests that may be slower
cd "$PROJECT_ROOT"
$PYTHON_CMD -m pytest \
    pat2vec/tests/test_fast_database_backend.py \
    pat2vec/tests/test_fast_get_methods.py \
    pat2vec/tests/test_fast_integration_single_source.py \
    pat2vec/tests/test_fast_database_write_cycle.py \
    pat2vec/tests/test_database_backend.py \
    pat2vec/tests/test_methods_get.py \
    pat2vec/tests/test_util_methods_get.py \
    -v \
    --tb=short \
    --disable-warnings

echo "================================"
echo "Fast local test suite completed successfully!"
