"""Temporary directory setup for notebook execution.

Usage:
    from nb_temp_setup import (
        setup_nb_temp_dir,
        cleanup_nb_temp_dir,
        get_notebook_port_offset,
    )

    nb_temp_dir, repo_root = setup_nb_temp_dir()
    # ... run notebook ...
    cleanup_nb_temp_dir()

Returns tuple of (temp_directory_path, repository_root_path)
"""

import os
import shutil
import tempfile
from pathlib import Path


def setup_nb_temp_dir():
    """Create temporary directory for notebook outputs.

    Returns:
        Tuple of (temp_directory_path, repository_root_path)

    """
    repo_root = Path.cwd().parent.parent.resolve()
    nb_temp_dir = Path(tempfile.mkdtemp(prefix="nb_work_", dir="/tmp"))

    return str(nb_temp_dir), str(repo_root)


def cleanup_nb_temp_dir():
    """Clean up temporary directories created by setup_nb_temp_dir."""
    for temp_path in Path(tempfile.gettempdir()).glob("nb_work_*"):
        if temp_path.exists() and temp_path.is_dir():
            try:
                shutil.rmtree(temp_path)
            except Exception:
                pass


def get_notebook_port_offset():
    """Get port offset for notebook-specific Docker containers.

    Uses environment variable NOTEBOOK_PORT_OFFSET if set,
    otherwise returns a default value based on the current user's UID.

    Returns:
        Integer port offset (typically 0-10)

    """
    return int(os.environ.get("NOTEBOOK_PORT_OFFSET", "0"))
