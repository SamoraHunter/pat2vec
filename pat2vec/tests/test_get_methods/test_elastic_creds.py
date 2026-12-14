import os

username = "test_user"
password = os.environ.get("TEST_ELASTIC_PASSWORD", "")
api_key = None
hosts = ["http://127.0.0.1:19200"]
