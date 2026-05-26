"""
Sanitization Utilities Module.

Provides functions for sanitizing user-derived strings (table names,
column names, etc.) for safe use in file paths and log messages.

Security Concerns Addressed:
    - Path traversal attacks (../, /)
    - Windows reserved filenames (CON, NUL, etc.)
    - Control characters in logs (log injection)
    - Unicode normalization issues

Usage:
    from validator.utils.sanitization import sanitize_filename, sanitize_for_log, get_sanitization_config
    
    config = app_config  # Pydantic AppConfig or dict
    safe_path = output_dir / sanitize_filename(table_name, config=config)
    logger.info("Processing %s", sanitize_for_log(table_name, config=config))
"""

import re
import unicodedata
from typing import Any, Dict, Optional, Set, Union


# Windows reserved names that cannot be used as filenames
WINDOWS_RESERVED: Set[str] = {
    "CON", "PRN", "AUX", "NUL",
    "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8", "COM9",
    "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
}

# Characters that are invalid in Windows filenames
INVALID_FILENAME_CHARS = re.compile(r'[<>:"/\\|?*\x00-\x1f]')

# Control characters that could be used for log injection
CONTROL_CHARS = re.compile(r'[\x00-\x1f\x7f]')


def sanitize_filename(name: str, max_length: Optional[int] = None, config: Optional[Union[Dict[str, Any], Any]] = None) -> str:
    """Sanitize identifier for safe filesystem use.
    
    Handles:
        - Path traversal attempts (../, /)
        - Windows reserved names (CON, NUL, etc.)
        - Control characters and invalid chars
        - Length limits
    
    Args:
        name: Raw table/column/schema name from database.
        max_length: Maximum filename length. If None, read from config (default 200).
        config: Application configuration (dict or Pydantic AppConfig model) for defaults.
    
    Returns:
        Safe filename string that can be used on any filesystem.
    
    Examples:
        >>> sanitize_filename("MY TABLE")
        'MY TABLE'
        >>> sanitize_filename("COL/NAME")
        'COL_NAME'
        >>> sanitize_filename("../../../etc/passwd")
        '______etc_passwd'
        >>> sanitize_filename("CON")
        '_CON'
        >>> sanitize_filename("")
        '_empty_'
    """
    # Get display config for length limits
    if max_length is None:
        max_length = _get_filename_max_length(config)
    
    max_ext_length = _get_extension_max_length(config)
    
    if not name:
        return "_empty_"
    
    # Normalize Unicode to NFC form
    sanitized = unicodedata.normalize("NFC", name)
    
    # Replace invalid filename characters with underscore
    sanitized = INVALID_FILENAME_CHARS.sub("_", sanitized)
    
    # Replace path traversal patterns
    sanitized = sanitized.replace("..", "__")
    
    # Handle Windows reserved names (case-insensitive)
    name_upper = sanitized.upper()
    # Check if name matches reserved name or reserved name with extension (e.g., CON.txt)
    base_name = name_upper.split(".")[0] if "." in name_upper else name_upper
    if base_name in WINDOWS_RESERVED:
        sanitized = f"_{sanitized}"
    
    # Truncate to max length, preserving extension if present
    if len(sanitized) > max_length:
        if "." in sanitized:
            # Preserve extension
            parts = sanitized.rsplit(".", 1)
            ext = parts[1][:max_ext_length]  # Max extension length
            base = parts[0][:max_length - len(ext) - 1]
            sanitized = f"{base}.{ext}"
        else:
            sanitized = sanitized[:max_length]
    
    # Remove trailing spaces and dots (Windows doesn't like them)
    sanitized = sanitized.rstrip(" .")
    
    # If we ended up with an empty string, use placeholder
    if not sanitized:
        return "_empty_"
    
    return sanitized


def sanitize_for_log(value: str, max_length: Optional[int] = None, config: Optional[Union[Dict[str, Any], Any]] = None) -> str:
    """Sanitize string for safe logging.
    
    Removes control characters that could be used for log injection attacks
    (e.g., newlines that could forge log entries).
    
    Args:
        value: Raw string value to sanitize.
        max_length: Maximum length of output. If None, read from config (default 500).
        config: Application configuration (dict or Pydantic AppConfig model) for defaults.
    
    Returns:
        Safe string for logging, with control characters removed.
    
    Examples:
        >>> sanitize_for_log("normal text")
        'normal text'
        >>> sanitize_for_log("line1\\nline2")
        'line1line2'
        >>> sanitize_for_log("")
        '<empty>'
        >>> sanitize_for_log(None)
        '<None>'
    """
    if max_length is None:
        max_length = _get_log_output_max_length(config)
    
    if value is None:
        return "<None>"
    
    if not value:
        return "<empty>"
    
    # Remove control characters (newlines, tabs, etc.)
    sanitized = CONTROL_CHARS.sub("", value)
    
    # Truncate to max length
    if len(sanitized) > max_length:
        sanitized = sanitized[:max_length] + "..."
    
    return sanitized


def _get_filename_max_length(config: Optional[Union[Dict[str, Any], Any]]) -> int:
    """Get maximum filename length from config."""
    if config is None:
        return 200
    
    if isinstance(config, dict):
        display_config = config.get("display", {})
        if isinstance(display_config, dict):
            return display_config.get("max_filename_length", 200)
    else:
        if hasattr(config, "display") and hasattr(config.display, "max_filename_length"):
            return config.display.max_filename_length
    
    return 200


def _get_extension_max_length(config: Optional[Union[Dict[str, Any], Any]]) -> int:
    """Get maximum file extension length from config."""
    if config is None:
        return 10
    
    if isinstance(config, dict):
        display_config = config.get("display", {})
        if isinstance(display_config, dict):
            return display_config.get("max_file_extension_length", 10)
    else:
        if hasattr(config, "display") and hasattr(config.display, "max_file_extension_length"):
            return config.display.max_file_extension_length
    
    return 10


def _get_log_output_max_length(config: Optional[Union[Dict[str, Any], Any]]) -> int:
    """Get maximum log output length from config."""
    if config is None:
        return 500
    
    if isinstance(config, dict):
        display_config = config.get("display", {})
        if isinstance(display_config, dict):
            return display_config.get("max_log_output_length", 500)
    else:
        if hasattr(config, "display") and hasattr(config.display, "max_log_output_length"):
            return config.display.max_log_output_length
    
    return 500



def normalize_unicode(value: Optional[str]) -> Optional[str]:
    """Normalize Unicode string to NFC form.
    
    NFC (Canonical Decomposition, followed by Canonical Composition) is the
    most interoperable form for text processing.
    
    Handles cases like:
        - é (U+00E9 precomposed) vs e + combining acute (U+0065 U+0301)
        - ñ (U+00F1) vs n + combining tilde (U+006E U+0303)
    
    Args:
        value: Unicode string to normalize, or None.
    
    Returns:
        NFC-normalized string, or None if input is None.
    """
    if value is None:
        return None
    return unicodedata.normalize("NFC", value)
