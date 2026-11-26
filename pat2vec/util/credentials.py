"""CogStack credential management and validation.

This module provides credential configuration and validation for Elasticsearch
connections. Support for environment variable overrides is available:

- ELASTIC_HOSTS: Override hosts (comma-separated list of URLs)
- ELASTIC_USERNAME: Override default username
- ELASTIC_PASSWORD: Override default password
- ELASTIC_API_KEY: Override default API key (for API key authentication)
- ELASTIC_HOST_NAME: Override host name
- ELASTIC_PORT: Override port (default: 19200 for test instances)
- ELASTIC_SCHEME: Override scheme (http/https, default: https)

For UMLS API authentication:
- UMLS_API_KEY: Primary environment variable for UMLS API key
- UMLSAPI_KEY: Alternative environment variable for UMLS API key

Authentication methods:
- Basic auth: Configure username and password in credentials.py or via env vars
- API key auth: Configure api_key in credentials.py or via ELASTIC_API_KEY env var
- Only ONE method is required (either basic OR API key)

Any questions on what these details are please contact your local CogStack administrator.
"""

import os

hosts: list[str] = [  # Dummy Elasticsearch URL (test instance port)
    "http://localhost:19200",
]  # This is a list of your CogStack ElasticSearch instances.

# These are your login details (either via http_auth or API) Should be in str format
username: str = (
    "dummy_user"  # Warning, copy this file to gloabal_files before inputting credentials
)
# getpass.getpass(prompt='Enter your password for username:{}'.format(username))
password: str = "dummy_password"

api_key: str | None = None

host_name: str = "localhost"

port: str = "19200"

scheme: str = "http"


def validate_credentials(
    username_arg: str | None = None,
    password_arg: str | None = None,
    hosts_arg: list | None = None,
    api_key_arg: str | None = None,
) -> tuple[bool, list[str]]:
    """Validate credential configuration before attempting Elasticsearch connection.

    Performs early validation of credentials to provide clear error messages
    before trying to connect to Elasticsearch. Supports both basic authentication
    (username/password) and API key authentication.

    Args:
    ----
        username_arg: Username for authentication. If None, reads from os.environ
            or uses environment variable ELASTIC_USERNAME. Required for basic auth.
        password_arg: Password for authentication. If None, reads from os.environ
            or uses environment variable ELASTIC_PASSWORD. Required for basic auth.
        hosts_arg: List of Elasticsearch host URLs. If None, defaults to localhost.
        api_key_arg: API key for authentication. If None, reads from os.environ
            or uses environment variable ELASTIC_API_KEY. Optional. When provided,
            only hosts validation is required (not username/password).

    Returns:
    -------
        tuple[bool, list[str]]: (is_valid, error_messages)
            - is_valid: True if all validations pass, False otherwise
            - error_messages: List of error message strings (empty if valid)

    Example:
    -------
        >>> is_valid, errors = validate_credentials()
        >>> if not is_valid:
        ...     for err in errors:
        ...         print(f"Error: {err}")

    Raises:
    ------
        ValueError: If credentials are invalid or missing.

    """
    errors: list[str] = []

    resolved_username = username_arg
    resolved_password = password_arg
    resolved_hosts = hosts_arg
    resolved_api_key = api_key_arg

    if resolved_username is None:
        resolved_username = os.environ.get("ELASTIC_USERNAME")
    if resolved_password is None:
        resolved_password = os.environ.get("ELASTIC_PASSWORD")
    if resolved_hosts is None:
        resolved_hosts = hosts
    if resolved_api_key is None:
        resolved_api_key = os.environ.get("ELASTIC_API_KEY")

    api_key_provided = bool(resolved_api_key and resolved_api_key.strip())

    if not api_key_provided:
        if not resolved_username or not isinstance(resolved_username, str):
            errors.append(
                "Username is missing or invalid. Set ELASTIC_USERNAME environment variable "
                "or configure username in credentials.py",
            )
        elif not resolved_username.strip():
            errors.append(
                "Username cannot be empty or whitespace-only. "
                "Set ELASTIC_USERNAME environment variable or configure username in credentials.py",
            )

        if not resolved_password or not isinstance(resolved_password, str):
            errors.append(
                "Password is missing or invalid. Set ELASTIC_PASSWORD environment variable "
                "or configure password in credentials.py",
            )
        elif not resolved_password.strip():
            errors.append(
                "Password cannot be empty or whitespace-only. "
                "Set ELASTIC_PASSWORD environment variable or configure password in credentials.py",
            )

    if (
        not resolved_hosts
        or not isinstance(resolved_hosts, list)
        or len(resolved_hosts) == 0
    ):
        errors.append(
            "At least one Elasticsearch host must be configured. "
            "Set ELASTIC_HOSTS environment variable (comma-separated) or configure hosts in credentials.py",
        )
    elif any(not isinstance(h, str) or not h.strip() for h in resolved_hosts):
        invalid_hosts = [
            h for h in resolved_hosts if not isinstance(h, str) or not h.strip()
        ]
        errors.append(
            f"Invalid host(s) configured: {invalid_hosts}. "
            "All hosts must be non-empty strings with valid URLs.",
        )

    is_valid = len(errors) == 0

    return is_valid, errors


# NLM authentication
# The UMLS REST API requires a UMLS account for the authentication described below.
# If you do not have a UMLS account, you may apply for a license on the UMLS Terminology Services (UTS) website.
# https://documentation.uts.nlm.nih.gov/rest/authentication.html

umls_api_key: str = "dummy_umls_api_key"


def get_umls_api_key() -> str:
    """Get UMLS API key from environment variables or default credentials.

    Returns the UMLS API key for authenticating with the UMLS REST API.
    Supports the following lookup order:

    1. UMLS_API_KEY environment variable (preferred)
    2. UMLSAPI_KEY environment variable (alternative)
    3. Default value defined in credentials.py

    Environment Variables:
        UMLS_API_KEY: Primary environment variable for UMLS API key
        UMLSAPI_KEY: Alternative environment variable for UMLS API key

    Returns:
    -------
        str: The UMLS API key string

    Example:
    -------
        >>> api_key = get_umls_api_key()
        >>> print(f"Using UMLS API key: {api_key[:8]}...")

    Note:
    ----
        For production use, set the UMLS_API_KEY environment variable instead of
        hardcoding credentials. Never commit actual API keys to version control.

    """
    return os.environ.get("UMLS_API_KEY", os.environ.get("UMLSAPI_KEY", umls_api_key))


snomed_api_key: str = "dummy_snomed_api_key"


def get_snomed_api_key() -> str:
    """Get SNOMED API key from environment variables or default credentials.

    Returns the SNOMED API key for authenticating with SNOMED International
    and TRUD services. Supports the following lookup order:

    1. SNOMED_API_KEY environment variable (preferred)
    2. Default value defined in credentials.py

    Environment Variables:
        SNOMED_API_KEY: Primary environment variable for SNOMED API key

    Returns:
    -------
        str: The SNOMED API key string

    Example:
    -------
        >>> api_key = get_snomed_api_key()
        >>> print(f"Using SNOMED API key: {api_key[:8]}...")

    Note:
    ----
        For production use, set the SNOMED_API_KEY environment variable instead of
        hardcoding credentials. Never commit actual API keys to version control.

    """
    return os.environ.get("SNOMED_API_KEY", snomed_api_key)


def get_api_key_from_file(api_key_path: str) -> str:
    """Read API key from a simple text file containing only the API key.

    This function allows users to specify a path to a file that contains
    only an API key (with optional whitespace trimming). This is useful when
    you want to store the API key in a separate file rather than editing
    credentials.py directly.

    The file can contain:
        - Just the API key
        - The API key with leading/trailing whitespace (automatically trimmed)
        - Comments and empty lines are NOT supported (use full credentials.py)

    Args:
    ----
        api_key_path: Path to a text file containing only the API key.

    Returns:
    -------
        str: The API key string read from the file.

    Raises:
    ------
        FileNotFoundError: If the provided path does not exist.
        ValueError: If the file is empty or contains no valid API key.

    Example:
    -------
        >>> api_key = get_api_key_from_file("/path/to/api_key.txt")
        >>> print(f"Loaded API key: {api_key[:8]}...")

    Note:
    ----
        For security, ensure the API key file has appropriate permissions
        and is not committed to version control.

    """
    from pathlib import Path

    if not api_key_path or not isinstance(api_key_path, str):
        msg = "API key path must be a non-empty string"
        raise ValueError(msg)

    resolved_path = Path(api_key_path).resolve()

    base_paths: list[Path] = [Path.cwd()]

    credentials_module = Path("pat2vec/util/credentials.py")
    if credentials_module.exists():
        base_paths.append(credentials_module.parent.resolve())

    tmp_base = Path("/tmp").resolve()
    try:
        resolved_path.relative_to(tmp_base)
        base_paths.append(tmp_base)
    except ValueError:
        pass

    for base in base_paths:
        try:
            resolved_path.relative_to(base)
            break
        except ValueError:
            continue
    else:
        msg = f"Access denied: path '{api_key_path}' escapes allowed directories"
        raise ValueError(msg)

    if not resolved_path.exists():
        msg = f"API key file not found: {api_key_path}"
        raise FileNotFoundError(msg)

    with open(resolved_path) as f:
        content = f.read().strip()

    if not content:
        msg = (
            f"API key file '{api_key_path}' is empty. "
            "Please add your Elasticsearch API key to the file."
        )
        raise ValueError(msg)

    return content
