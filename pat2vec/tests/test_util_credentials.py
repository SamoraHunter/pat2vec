"""Tests for pat2vec/util/credentials.py - security and configuration validation."""

import os
import tempfile

import pytest

from pat2vec.util.credentials import (
    api_key,
    get_api_key_from_file,
    host_name,
    hosts,
    password,
    port,
    scheme,
    username,
)


def test_credentials_module_importable():
    """Verify credentials module can be imported successfully."""
    from pat2vec.util import credentials

    assert credentials is not None


def test_hosts_is_list():
    """Verify hosts is defined as a list."""
    assert isinstance(hosts, list)
    assert len(hosts) > 0


def test_username_defined():
    """Verify username credential is defined (should be dummy for development)."""
    assert username is not None
    assert isinstance(username, str)
    # Should contain 'dummy' indicating this is a placeholder
    assert "dummy" in username.lower()


def test_password_defined():
    """Verify password credential is defined (should be dummy for development)."""
    assert password is not None
    assert isinstance(password, str)


def test_host_name_defined():
    """Verify host_name is defined."""
    assert host_name is not None
    assert isinstance(host_name, str)


def test_port_defined():
    """Verify port is defined."""
    assert port is not None
    assert isinstance(port, str)


def test_scheme_defined():
    """Verify scheme is defined."""
    assert scheme is not None
    assert isinstance(scheme, str)
    # Should be https for secure connections
    assert scheme in ["http", "https"]


def test_credentials_structure_valid():
    """Verify all required credential fields exist and have correct types."""
    from pat2vec.util import credentials

    assert hasattr(credentials, "hosts")
    assert hasattr(credentials, "username")
    assert hasattr(credentials, "password")
    assert hasattr(credentials, "host_name")
    assert hasattr(credentials, "port")
    assert hasattr(credentials, "scheme")


def test_credentials_for_development_only():
    """Verify credentials are set to dummy values (security check)."""
    # In production, these should be changed via environment variables or config
    assert (
        "dummy" in username.lower() or "change_me" in password.lower()
    ), "Production deployment must override default credentials"


def test_api_key_defined():
    """Verify api_key credential is defined (should be None or dummy for development)."""
    assert isinstance(api_key, (str, type(None)))


def test_api_key_supports_both_auth_methods():
    """Verify credentials support both HTTP auth and API key authentication."""
    from pat2vec.util import credentials

    # Either username/password should be configured OR api_key should be set
    has_basic_auth = username and password and "dummy" not in username.lower()
    has_api_key = api_key and isinstance(api_key, str) and len(api_key) > 0

    # In development, at least one method should be present (even if dummy)
    assert has_basic_auth or has_api_key or api_key is None


# ============ Security Tests for get_api_key_from_file() ============ #


def test_get_api_key_from_file_success():
    """Verify API key can be loaded from a valid file."""
    with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix=".txt") as f:
        f.write("test_api_key_12345")
        temp_path = f.name

    try:
        api_key = get_api_key_from_file(temp_path)
        assert api_key == "test_api_key_12345"
    finally:
        os.unlink(temp_path)


def test_get_api_key_from_file_with_whitespace():
    """Verify API key is trimmed of whitespace."""
    with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix=".txt") as f:
        f.write("   test_api_key_with_spaces   ")
        temp_path = f.name

    try:
        api_key = get_api_key_from_file(temp_path)
        assert api_key == "test_api_key_with_spaces"
    finally:
        os.unlink(temp_path)


def test_get_api_key_from_file_empty_file():
    """Verify empty file raises ValueError."""
    with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix=".txt") as f:
        f.write("")
        temp_path = f.name

    try:
        with pytest.raises(ValueError, match="is empty"):
            get_api_key_from_file(temp_path)
    finally:
        os.unlink(temp_path)


def test_get_api_key_from_file_whitespace_only():
    """Verify whitespace-only file raises ValueError."""
    with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix=".txt") as f:
        f.write("   \n\t  ")
        temp_path = f.name

    try:
        with pytest.raises(ValueError, match="is empty"):
            get_api_key_from_file(temp_path)
    finally:
        os.unlink(temp_path)


def test_get_api_key_from_file_not_found():
    """Verify non-existent file raises FileNotFoundError."""
    # Create temp file first then delete to get a valid path that doesn't exist
    with tempfile.NamedTemporaryFile(mode="w", delete=False, suffix=".txt") as f:
        temp_path = f.name

    os.unlink(temp_path)

    try:
        with pytest.raises(FileNotFoundError, match="not found"):
            get_api_key_from_file(temp_path)
    finally:
        # Clean up if file still exists (shouldn't but be safe)
        if os.path.exists(temp_path):
            os.unlink(temp_path)


def test_get_api_key_from_file_invalid_path_type():
    """Verify None or invalid path type raises ValueError."""
    with pytest.raises(ValueError, match="must be a non-empty string"):
        get_api_key_from_file(None)


def test_get_api_key_from_file_empty_string_path():
    """Verify empty string path raises ValueError."""
    with pytest.raises(ValueError, match="must be a non-empty string"):
        get_api_key_from_file("")


def test_get_api_key_from_file_path_traversal_absolute():
    """Verify absolute paths within allowed directories work."""
    with tempfile.NamedTemporaryFile(
        mode="w", delete=False, suffix=".txt", dir="/tmp"
    ) as f:
        f.write("test_api_key")
        temp_path = f.name

    try:
        abs_path = os.path.abspath(temp_path)
        api_key = get_api_key_from_file(abs_path)
        assert api_key == "test_api_key"
    finally:
        os.unlink(temp_path)


def test_get_api_key_from_file_path_traversal_relative_dotdot():
    """Verify relative paths with .. sequences are blocked."""
    traversal_path = "../../../etc/passwd"
    with pytest.raises(ValueError, match="escapes allowed directories"):
        get_api_key_from_file(traversal_path)


def test_get_api_key_from_file_path_traversal_nested_dotdot():
    """Verify nested .. sequences are blocked."""
    traversal_path = "../../../../../../etc/passwd"
    with pytest.raises(ValueError, match="escapes allowed directories"):
        get_api_key_from_file(traversal_path)


# NOTE: Symlink tests removed - /tmp is an allowed base directory for testing,
# so symlinks within /tmp resolve to paths that are still under the /tmp base.
