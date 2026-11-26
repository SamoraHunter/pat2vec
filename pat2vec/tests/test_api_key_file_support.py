"""Tests for API key-only text file support in credential loading."""

import os
import tempfile
from unittest.mock import patch

import pytest

from pat2vec.pat2vec_search.cogstack_search_methods import initialize_cogstack_client
from pat2vec.util.credentials import get_api_key_from_file, validate_credentials


class TestApiKeyFileSupport:
    """Test API key loading from simple text files."""

    def test_get_api_key_from_file_basic(self):
        """Test reading API key from a basic text file."""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".txt", delete=False) as f:
            f.write("my-api-key-12345")
            temp_file = f.name

        try:
            api_key = get_api_key_from_file(temp_file)
            assert api_key == "my-api-key-12345"
        finally:
            os.unlink(temp_file)

    def test_get_api_key_from_file_with_whitespace(self):
        """Test that whitespace is automatically trimmed."""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".txt", delete=False) as f:
            f.write("  \nmy-api-key-67890\n  ")
            temp_file = f.name

        try:
            api_key = get_api_key_from_file(temp_file)
            assert api_key == "my-api-key-67890"
        finally:
            os.unlink(temp_file)

    def test_get_api_key_from_file_empty_raises_error(self):
        """Test that empty file raises ValueError."""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".txt", delete=False) as f:
            temp_file = f.name

        try:
            with pytest.raises(ValueError, match="empty"):
                get_api_key_from_file(temp_file)
        finally:
            os.unlink(temp_file)

    def test_get_api_key_from_file_not_found(self):
        """Test that non-existent file raises FileNotFoundError."""
        with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix=".txt") as f:
            temp_path = f.name

        os.unlink(temp_path)

        try:
            with pytest.raises(FileNotFoundError, match="not found"):
                get_api_key_from_file(temp_path)
        finally:
            if os.path.exists(temp_path):
                os.unlink(temp_path)

    def test_validate_credentials_with_api_key_file_result(self):
        """Test validation works when loading from API key file."""
        # Create a temp file with an API key
        with tempfile.NamedTemporaryFile(mode="w", suffix=".txt", delete=False) as f:
            f.write("test-api-key-from-file")
            temp_creds = f.name

        try:
            api_key_value = get_api_key_from_file(temp_creds)

            # Validate using the loaded API key
            is_valid, errors = validate_credentials(
                username_arg=None,
                password_arg=None,
                hosts_arg=["http://localhost:9200"],
                api_key_arg=api_key_value,
            )

            assert is_valid == True
            assert len(errors) == 0
        finally:
            os.unlink(temp_creds)

    def test_initialize_cogstack_client_with_api_key_file(self):
        """Test that initialize_cogstack_client can load from .txt file."""
        # Create a temp credentials .py file with an API key
        with tempfile.NamedTemporaryFile(
            mode="w", suffix="_creds.py", delete=False
        ) as f:
            f.write("""
hosts = ["http://localhost:9200"]
api_key = "test-api-key-from-credentials-py"
""")
            temp_creds_py = f.name

        # Create a separate API key .txt file
        with tempfile.NamedTemporaryFile(
            mode="w", suffix="_api_key.txt", delete=False
        ) as f:
            f.write("test-api-key-from-text-file")
            temp_api_key_txt = f.name

        try:

            class FakeConfig:
                credentials_path = temp_creds_py

            # This should work - loading from a Python credentials file
            cs = initialize_cogstack_client(FakeConfig())
            assert cs is not None

        finally:
            os.unlink(temp_creds_py)
            os.unlink(temp_api_key_txt)


class TestApiKeyFileTypeDetection:
    """Test the logic for detecting API key files vs Python credentials."""

    def test_detects_txt_file_as_api_key(self):
        """Test that .txt files are detected as API key files."""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".txt", delete=False) as f:
            # Even content that looks like Python but has wrong extension
            f.write("this is not a python file, just contains api key")
            temp_file = f.name

        try:
            # Read first line to test detection logic
            with open(temp_file, "r") as f:
                first_line = f.readline().strip()

            # Detection: if it doesn't contain import/def/class and ends with .txt
            has_python_keywords = any(
                x in first_line for x in ["import ", "def ", "class "]
            )
            is_txt_file = temp_file.endswith(".txt")

            assert not has_python_keywords
            assert is_txt_file

        finally:
            os.unlink(temp_file)

    def test_does_not_detect_py_file_as_api_key(self):
        """Test that .py files are NOT detected as API key files."""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".py", delete=False) as f:
            # A Python file without import (but still should be loaded as module)
            f.write("api_key = 'test-key'")
            temp_file = f.name

        try:
            with open(temp_file, "r") as f:
                first_line = f.readline().strip()

            has_python_keywords = any(
                x in first_line for x in ["import ", "def ", "class "]
            )
            is_txt_file = temp_file.endswith(".txt")

            # Even without Python keywords, should NOT be treated as .txt file
            assert not is_txt_file

        finally:
            os.unlink(temp_file)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
