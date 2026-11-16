"""Path safety utilities for file operations."""

from pathlib import Path


def safe_path_join(base: str | Path, *paths: str) -> Path:
    """Join paths safely to prevent directory traversal attacks.

    Ensures the resulting path stays within the base directory.

    Args:
        base: Base directory path
        *paths: Subpath components to join

    Returns:
        Safe resolved path within base directory

    Raises:
        ValueError: If the resulting path would escape the base directory

    Example:
        >>> safe_path_join("/tmp", "user_data", "file.txt")
        PosixPath('/tmp/user_data/file.txt')
        >>> safe_path_join("/tmp", "../etc/passwd")
        Traceback (most recent call last):
            ...
        ValueError: Invalid path attempt: ../etc/passwd escapes base directory

    """
    base_path = Path(base).resolve()

    # Build the target path - handle empty paths case
    if not paths:
        return base_path

    target_path = base_path / Path(*paths)

    # Resolve to eliminate . and .. components
    resolved_target = target_path.resolve()

    # Check if resolved path is still within base directory
    try:
        resolved_target.relative_to(base_path)
    except ValueError as e:
        msg = f"Invalid path attempt: {'/'.join(paths)} escapes base directory"
        raise ValueError(msg) from e

    return resolved_target


def safe_file_read(base: str | Path, *paths: str) -> Path:
    """Get a safe file path for reading.

    Args:
        base: Base directory
        *paths: File path components

    Returns:
        Safe file path

    Raises:
        ValueError: If path would escape base directory
        FileNotFoundError: If file doesn't exist

    """
    file_path = safe_path_join(base, *paths)

    if not file_path.exists():
        msg = f"File not found: {file_path}"
        raise FileNotFoundError(msg)

    return file_path


def safe_file_write(base: str | Path, *paths: str) -> Path:
    """Get a safe file path for writing.

    Creates parent directories if needed.

    Args:
        base: Base directory
        *paths: File path components

    Returns:
        Safe file path

    Raises:
        ValueError: If path would escape base directory

    """
    file_path = safe_path_join(base, *paths)
    file_path.parent.mkdir(parents=True, exist_ok=True)

    return file_path
