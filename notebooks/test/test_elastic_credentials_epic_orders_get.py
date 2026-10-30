import os

username = os.environ.get("TEST_ELASTIC_USERNAME", "")
password = os.environ.get("TEST_ELASTIC_PASSWORD", "")
api_key = None
hosts = [os.environ.get("TEST_ELASTIC_HOST", "http://127.0.0.1:19200")]

if not username or not password:
    raise ValueError(
        "TEST_ELASTIC_USERNAME and TEST_ELASTIC_PASSWORD environment variables must be set"
    )
