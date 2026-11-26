"""Test configuration for VTE tests using environment variables."""

import os

# Get credentials from environment variables (preferred) or use defaults for development
username = os.environ.get("ELASTIC_USERNAME", "elastic")
password = os.environ.get("ELASTIC_PASSWORD", "test_password_123")
api_key = os.environ.get("ELASTIC_API_KEY", None)
hosts = [os.environ.get("ELASTIC_HOST", "http://127.0.0.1:19200")]
