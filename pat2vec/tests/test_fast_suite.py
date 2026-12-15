"""
Fast local test suite for pat2vec.

This module provides a lightweight, fast-running test suite that focuses on:
1. Core database backend functionality
2. Get method verification (the main user use case)
3. Utility functions without external dependencies

Run with: `pytest -m "fast"`
"""

# Note: This file uses relative imports which don't work when running from the
# tests directory directly. Use pytest pat2vec/tests/test_fast_*.py or
# ./scripts/test-fast.sh instead.
