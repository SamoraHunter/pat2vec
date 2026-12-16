"""Credentials for CogStack

Copy this file to your project root directory (alongside pat2vec and snomed_methods folders),
rename it to credentials.py, and fill in your details.

Authentication options:
1. API Key (recommended for new systems): Set api_key and leave username/password empty
2. Basic Auth: Set username and password, leave api_key empty

For questions, contact your local CogStack administrator.
"""

# Elasticsearch cluster hosts - list of URLs
hosts = [
    "https://localhost:8000",
]

# Authentication - choose ONE method below:

# Method 1: API Key (uncomment to use)
# api_key = "your_api_key_here"

# Method 2: Basic Auth (username/password) - uncomment and fill in
# username = "your_username"
# password = "your_password"

# Optional: For proxy/API authentication (rarely needed)
api_username = None
api_password = None

# Connection settings
host_name = "localhost"  # For reference only, not used by pat2vec
port = 8000  # For reference only, not used by pat2vec
scheme = "https"  # For reference only, not used by pat2vec
