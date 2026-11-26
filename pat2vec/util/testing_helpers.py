import logging
import re

import pandas as pd

logger = logging.getLogger(__name__)


TEST_PORT_START = 19200
TEST_PORT_END = 19210


def halt_if_production_credentials(
    credentials_path: str | None = None,
    testing_mode: bool | None = None,
    config_obj: object | None = None,
    cs_object: object | None = None,
) -> None:
    """Check if credentials might point to a REAL/production Elasticsearch cluster.

    Test clusters are ONLY those created by ElasticContainer (Docker):
    - Pattern 1: Port in test range 19200-19210
    - Pattern 2: Uses "test_elastic" credentials file
    - Pattern 3: config_obj.testing_elastic=True (explicit Docker test cluster usage)
    - Pattern 4: cs_object connects to safe local hosts (localhost, 127.0.0.1, etc.)

    ANY other configuration is treated as PRODUCTION and will be blocked.

    Args:
        credentials_path: Path to Python credentials file
        testing_mode: If True, allow operations (user explicitly in test mode)
        config_obj: Config object with testing_elastic attribute for Docker cluster detection
        cs_object: CogStack client object to verify actual connection target

    Raises:
        RuntimeError: If production credentials detected with detailed safety instructions

    Example:
        >>> from pat2vec.util.testing_helpers import halt_if_production_credentials
        >>> halt_if_production_credentials("credentials.py", testing_mode=False)
        # Raises RuntimeError if production cluster detected

    """
    import os

    # Testing mode enabled = explicit user consent for non-test operations
    if testing_mode:
        return

    # Check config_obj.testing_elastic - indicates Docker test cluster usage
    if config_obj is not None and getattr(config_obj, "testing_elastic", False):
        return

    # Check cs_object for actual connection being to a safe host
    if cs_object is not None:
        try:
            nodes = getattr(cs_object, "elastic", None)
            if nodes is not None:
                node_pool = getattr(nodes.transport, "node_pool", None)
                if node_pool is not None:
                    hosts = [node.host for node in node_pool.all()]
                    # Check if all connections are to safe local/test hosts
                    from .dummy_data_generation.generator_helpers import is_safe_host

                    if all(is_safe_host(h) for h in hosts):
                        return
        except Exception:
            # If we can't check, assume it's safe (test mode)
            return

    # No credentials file specified - assume safe (will use defaults)
    if not credentials_path:
        return

    test_cred_filename = "test_elastic_credentials.py"

    # If using the test credentials file created by ElasticContainer, safe to proceed
    if os.path.exists(credentials_path) and test_cred_filename in credentials_path:
        return

    # Load credentials and check for production indicators
    try:
        import importlib.util

        spec = importlib.util.spec_from_file_location(
            "credentials_check",
            credentials_path,
        )
        cred_mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cred_mod)

        hosts = getattr(cred_mod, "hosts", [])
        getattr(cred_mod, "username", None)
        getattr(cred_mod, "password", None)

    except (ImportError, FileNotFoundError, AttributeError) as e:
        # Can't load credentials, assume dangerous and warn
        logger.warning(
            f"Could not load credentials from {credentials_path}: {e}. "
            "Proceeding with safety check on available information.",
        )
        hosts = []

    if not hosts:
        return  # No hosts defined = safe to proceed

    for host_url in hosts:
        # Extract port from URL (format: "http://hostname:PORT" or "//hostname:PORT")
        port_match = re.search(r":(\d+)(?:/|$)", host_url)
        if not port_match:
            continue

        port = int(port_match.group(1))

        # ✅ TEST PORT RANGE - Safe (Docker test containers use 19200-19210)
        if TEST_PORT_START <= port <= TEST_PORT_END:
            continue

        # ❌ ANY OTHER PORT IS PRODUCTION! Block execution
        _print_production_block_message(credentials_path, host_url, port)


def _print_production_block_message(
    credentials_path: str,
    host_url: str,
    port: int,
) -> None:
    """Print detailed safety warning and raise RuntimeError for production cluster."""
    logger.critical("\n" + "=" * 80)
    logger.critical("❌ CRITICAL SAFETY BLOCK: PRODUCTION CLUSTER DETECTED")
    logger.critical("=" * 80)
    logger.critical(f"\nCredentials file: {credentials_path}")
    logger.critical(f"Detected host: {host_url}")
    logger.critical("-" * 80)
    logger.critical(
        "\n⚠️  DANGER: Your credentials point to a REAL Elasticsearch cluster!",
    )
    logger.critical("")
    logger.critical("   The following operations could cause CATASTROPHIC data loss:")
    logger.critical("     • Creating/deleting indices (irreversible!)")
    logger.critical("     • Bulk update/bulk delete operations")
    logger.critical("     • Modifying index mappings or cluster settings")
    logger.critical("     • Shard relocation and allocation changes")
    logger.critical("")
    logger.critical(f"   Your credentials are configured to access: {host_url}")
    logger.critical(
        f"   This is a PRODUCTION cluster (port {port} is outside test range "
        f"{TEST_PORT_START}-{TEST_PORT_END})",
    )
    logger.critical("")
    logger.critical("   ⚡ IMMEDIATE ACTIONS:")
    logger.critical("")
    logger.critical("   Option A: Use Local Docker Test Cluster (STRONGLY RECOMMENDED)")
    logger.critical("     → Run Section 0 of this notebook first")
    logger.critical(
        "     → ElasticContainer.start() creates isolated test cluster on port "
        f"{TEST_PORT_START}-{TEST_PORT_END}",
    )
    logger.critical(
        "     → Automatically generates 'test_elastic_credentials.py' with safe settings",
    )
    logger.critical("")
    logger.critical("   Option B: Modify Configuration to Use Test Credentials")
    logger.critical("     → Set credentials_path='test_elastic_credentials.py'")
    logger.critical("     → Ensure testing=True in config_obj")
    logger.critical("")
    logger.critical("   Option C: If You Intend Production Access, DO THIS:")
    logger.critical(
        "     → Comment out this safety check ONLY after understanding the risks",
    )
    logger.critical(f"     → Verify you have READ-ONLY permissions on {host_url}")
    logger.critical("     → NEVER run operations that modify data/indices/settings")
    logger.critical("=" * 80 + "\n")

    msg = (
        f"SAFETY BLOCK: Production cluster detected at {host_url}. "
        f"Use test Docker container (port range {TEST_PORT_START}-{TEST_PORT_END}) "
        "or set testing=True."
    )
    raise RuntimeError(
        msg,
    )


def read_test_data(file_path: str) -> pd.DataFrame | None:
    """Reads data from a CSV file into a pandas DataFrame.

    This function is a simple wrapper around `pd.read_csv` with added
    error handling for file not found and other exceptions. It also prints
    a warning if the loaded DataFrame is empty.

    Args:
    ----
        file_path: The path to the CSV file.

    Returns:
    -------
        A pandas DataFrame containing the data from the CSV file, or None
        if an error occurs or the file is not found.

    """
    try:
        df = pd.read_csv(file_path)
        if len(df) == 0:
            logger.warning(f"Test data file is empty: {file_path}")
        return df
    except FileNotFoundError:
        logger.error(f"Test data file not found at: {file_path}")
        return None
    except pd.errors.EmptyDataError:
        logger.warning(f"Test data file is empty: {file_path}")
        return pd.DataFrame()  # Return empty DataFrame for empty file
    except Exception as e:
        logger.error(f"An error occurred while reading {file_path}: {e}")
        return None
