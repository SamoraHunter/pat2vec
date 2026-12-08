import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))


def _docker_ok() -> bool:
    """Check if Docker daemon is reachable.

    Returns True if Docker CLI exists AND docker info succeeds.
    Also checks alternate socket locations if the default fails.
    """
    env = os.environ.get("DOCKER_AVAILABLE")
    if env is not None:
        return env.lower() == "true"

    if not shutil.which("docker"):
        return False

    try:
        result = subprocess.run(
            ["docker", "info"],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if result.returncode == 0:
            return True

        for socket_path in (
            "/var/run/docker.sock",
            "/run/docker.sock",
            f"/run/user/{os.getuid()}/docker.sock",
        ):
            if os.path.exists(socket_path):
                env_copy = os.environ.copy()
                env_copy["DOCKER_HOST"] = f"unix://{socket_path}"
                result = subprocess.run(
                    ["docker", "info"],
                    capture_output=True,
                    text=True,
                    timeout=10,
                    env=env_copy,
                )
                if result.returncode == 0:
                    return True

        return False
    except (subprocess.TimeoutExpired, Exception):
        return False


requires_docker = pytest.mark.skipif(
    not _docker_ok(),
    reason="Docker daemon not reachable on this runner",
)


def pytest_collection_modifyitems(config, items):
    """Auto-skip tests that require Docker when Docker is unavailable."""
    if _docker_ok():
        return

    skip_marker = pytest.mark.skip(reason="Docker daemon not reachable on this runner")
    for item in items:
        if "requires_docker" in item.keywords:
            item.add_marker(skip_marker)
