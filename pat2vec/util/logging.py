"""Structured Logging Module

Provides production-grade logging with:
- RotatingFileHandler for bounded log growth
- TimedRotatingFileHandler for time-based rotation
- Structured log format with context (patient_id, stage, batch_type)
- Configurable verbosity per environment
"""

import logging
from datetime import datetime, timezone
from pathlib import Path

try:
    from .config_schema import LogRotationConfig
except ImportError:

    class LogRotationConfig:
        def __init__(self):
            self.max_bytes = 10_485_760
            self.backup_count = 5


class ContextFilter(logging.Filter):
    """Add structured context to log records."""

    def __init__(self):
        super().__init__()
        self.default_context = {}

    def set_context(self, **context):
        self.default_context.update(context)

    def clear_context(self):
        self.default_context.clear()

    def filter(self, record):
        for key, value in self.default_context.items():
            if not hasattr(record, key):
                setattr(record, key, value)
        return True


class HumanReadableFormatter(logging.Formatter):
    """Human-readable log formatter with context."""

    def format(self, record):
        context_parts = []
        for attr in ["patient_id", "stage", "batch_type", "source"]:
            if hasattr(record, attr) and getattr(record, attr) is not None:
                context_parts.append(f"{attr}={getattr(record, attr)}")

        if context_parts:
            record.msg = f"[{', '.join(context_parts)}] {record.msg}"

        return super().format(record)


class CompactJsonFormatter(logging.Formatter):
    """JSON formatter for machine parsing and log aggregation."""

    def format(self, record):
        log_entry = {
            "timestamp": datetime.fromtimestamp(
                record.created,
                tz=timezone.utc,
            ).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }

        for attr in ["patient_id", "stage", "batch_type", "source"]:
            if hasattr(record, attr):
                log_entry[attr] = getattr(record, attr)

        if record.exc_info:
            log_entry["exception"] = self.formatException(record.exc_info)

        return str(log_entry)


def setup_logging(
    name: str = "pat2vec",
    log_level: str | None = None,
    log_dir: Path | None = None,
    max_bytes: int | None = None,
    backup_count: int | None = None,
) -> logging.Logger:
    """Configure structured logging for pat2vec.

    Args:
        name: Logger name
        log_level: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
                   Defaults to INFO in production, DEBUG in notebooks
        log_dir: Directory for log files. If None, logs only to console
        max_bytes: Maximum log file size before rotation in bytes.
                   Optional - if provided, overrides config default.
                   Default from config: 10MB (10,485,760 bytes)
        backup_count: Number of rotated log files to keep.
                      Optional - if provided, overrides config default.
                      Default from config: 5 files

    Returns:
        Configured logger instance and context filter tuple

    Examples:
        >>> from pathlib import Path
        >>> logger, context_filter = setup_logging(
        ...     name="test_logger",
        ...     log_level="DEBUG",
        ...     log_dir=Path("/tmp/logs")
        ... )
        >>> logger.info("Test message", extra={"stage": "initialization"})
        # 2024-01-01 10:00:00 | INFO     | test_logger | [stage=initialization] Test message

        Using config schema:
        >>> from pat2vec.util.config_schema import ConfigSchema
        >>> config = ConfigSchema()
        >>> logger, ctx = setup_logging(
        ...     log_dir=Path("/tmp/logs"),
        ...     max_bytes=config.log_rotation.max_bytes,
        ...     backup_count=config.log_rotation.backup_count
        ... )

    """
    logger = logging.getLogger(name)

    if log_level is None:
        import sys

        log_level = "DEBUG" if hasattr(sys, "gettrace") and sys.gettrace() else "INFO"

    if max_bytes is None:
        max_bytes = 10_485_760
    if backup_count is None:
        backup_count = 5

    logger.setLevel(getattr(logging, log_level.upper()))

    context_filter = ContextFilter()
    logger.addFilter(context_filter)

    console_handler = logging.StreamHandler()
    console_handler.setLevel(log_level)
    console_formatter = HumanReadableFormatter(
        "%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )
    console_handler.setFormatter(console_formatter)
    logger.addHandler(console_handler)

    if log_dir:
        log_dir = Path(log_dir)
        log_dir.mkdir(parents=True, exist_ok=True)

        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        log_file = log_dir / f"{name}_{timestamp}.log"

        file_handler = logging.handlers.RotatingFileHandler(
            log_file,
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding="utf-8",
        )
        file_handler.setLevel(log_level)
        file_formatter = CompactJsonFormatter()
        file_handler.setFormatter(file_formatter)
        logger.addHandler(file_handler)

    logger.info("Logging initialized", extra={"stage": "initialization"})

    return logger, context_filter


class StructuredLogger:
    """Wrapper around structured logging with automatic context management.

    Usage:
        from pat2vec.util.logging import StructuredLogger

        logger = StructuredLogger()
        with logger.context(patient_id="12345", stage="extraction"):
            logger.info("Processing patient")

    Examples:
        >>> from pathlib import Path
        >>> logger = StructuredLogger(name="test_logger")
        >>> logger.set_context(patient_id="PAT_001", stage="analysis")
        >>> logger.info("Starting analysis")
        # 2024-01-01 10:00:00 | INFO     | test_logger | [patient_id=PAT_001, stage=analysis] Starting analysis

    """

    def __init__(
        self,
        name: str = "pat2vec",
        log_level: str | None = None,
        log_dir: Path | None = None,
        max_bytes: int | None = None,
        backup_count: int | None = None,
    ):
        self.logger, self.context_filter = setup_logging(
            name=name,
            log_level=log_level,
            log_dir=log_dir,
            max_bytes=max_bytes,
            backup_count=backup_count,
        )

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        pass

    def set_context(self, **context):
        """Set context that applies to all subsequent log messages."""
        self.context_filter.set_context(**context)

    def clear_context(self):
        """Clear current context."""
        self.context_filter.clear_context()

    def debug(self, message: str, **kwargs):
        """Log debug message with optional context override."""
        self.logger.debug(message, extra=kwargs)

    def info(self, message: str, **kwargs):
        """Log info message with optional context override."""
        self.logger.info(message, extra=kwargs)

    def warning(self, message: str, **kwargs):
        """Log warning message with optional context override."""
        self.logger.warning(message, extra=kwargs)

    def error(self, message: str, **kwargs):
        """Log error message with optional context override."""
        self.logger.error(message, extra=kwargs)

    def critical(self, message: str, **kwargs):
        """Log critical message with optional context override."""
        self.logger.critical(message, extra=kwargs)


def get_logger(name: str = "pat2vec") -> logging.Logger:
    """Get a logger instance without automatic context filtering.

    For new code, prefer StructuredLogger class which provides
    automatic context management.

    Args:
        name: Logger name

    Returns:
        Configured logger instance

    Examples:
        >>> logger = get_logger("my_module")
        >>> logger.info("Module initialized")

    """
    return logging.getLogger(name)
