"""Logging setup utilities.

Provides functionality to configure logging handlers for file and console output,
with support for log rotation and debug mode override via environment variable.
"""

import logging
import os
from logging import Logger
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Dict, Optional


class LoggingSetup:
    """Sets up logging handlers for file and console with optional rotation.
    
    Note: This is distinct from config/logging_config.LoggingConfig which is
    a Pydantic model for validating YAML configuration. This class actually
    configures the Python logging system.
    """

    @staticmethod
    def setup(log_file: Path, config: Optional[Dict[str, Any]] = None, resume: bool = False) -> Logger:
        """Setup logging with optional configuration.
        
        Args:
            log_file: Path to log file
            config: Optional logging config dict with keys:
                - log_level: Console log level (default: INFO)
                - file_log_level: File log level (default: DEBUG)
                - max_size_mb: Max size in MB before rotation (default: 10)
                - backup_count: Number of backup files to keep (default: 5)
                - enable_rotation: Whether to use rotation (default: True)
                - clear_on_start: Whether to clear log on startup (default: True, False when resume=True)
            resume: If True, append to existing logs instead of clearing them (resume mode)
                
        Note:
            VALIDATOR_DEBUG=1 environment variable overrides log_level to DEBUG.
            When rotation is enabled, backup files are named: validation.log.1, .2, etc.
            When resume=True, clear_on_start is automatically set to False.
            
        Returns:
            Configured root logger instance.
        """
        config = config or {}
        root_logger = logging.getLogger()
        
        # Check if debug mode is enabled via environment variable (takes precedence)
        try:
            debug_mode = os.getenv("VALIDATOR_DEBUG", "0") == "1"
        except (AttributeError, TypeError):
            debug_mode = False
        
        # Get log levels from config
        console_level_str = config.get("log_level", "INFO").upper()
        file_level_str = config.get("file_log_level", "DEBUG").upper()
        
        # Environment variable overrides config for console level
        if debug_mode:
            console_level = logging.DEBUG
            file_level = logging.DEBUG
        else:
            console_level = getattr(logging, console_level_str, logging.INFO)
            file_level = getattr(logging, file_level_str, logging.DEBUG)
        
        # Set root logger to most verbose level needed
        root_logger.setLevel(min(console_level, file_level))

        if root_logger.handlers:
            return root_logger

        # Optionally clear log file at the start of each run
        # When resume=True, never clear the log file (append instead)
        clear_on_start = config.get("clear_on_start", True)
        if resume:
            # Resume mode: disable clear_on_start to append logs instead of overwriting
            clear_on_start = False
        
        if clear_on_start and log_file.exists():
            log_file.unlink()
            root_logger.debug("Log file cleared at startup (clear_on_start=True)")
        elif resume and log_file.exists():
            root_logger.debug("Log file preserved for resume: appending to existing logs")

        # File handler with optional rotation
        file_formatter = logging.Formatter(
            "%(asctime)s - %(levelname)s - [%(name)s:%(funcName)s:%(lineno)d] - %(message)s"
        )
        
        enable_rotation = config.get("enable_rotation", True)
        if enable_rotation:
            max_bytes = config.get("max_size_mb", 10) * 1024 * 1024
            backup_count = config.get("backup_count", 5)
            file_handler = RotatingFileHandler(
                log_file,
                mode="a",  # Append mode required for rotation
                maxBytes=max_bytes,
                backupCount=backup_count,
                encoding="utf-8",
            )
        else:
            file_handler = logging.FileHandler(log_file, mode="a", encoding="utf-8")
        
        file_handler.setLevel(file_level)
        file_handler.setFormatter(file_formatter)

        # Console handler respects the log level (or debug override)
        console_formatter = logging.Formatter("%(asctime)s - %(levelname)s - %(message)s")
        stream_handler = logging.StreamHandler()
        stream_handler.setLevel(console_level)
        stream_handler.setFormatter(console_formatter)

        root_logger.addHandler(file_handler)
        root_logger.addHandler(stream_handler)
        
        if debug_mode:
            root_logger.debug("Debug logging enabled via VALIDATOR_DEBUG env var (overrides config)")

        return root_logger
