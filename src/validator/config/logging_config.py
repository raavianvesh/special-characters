"""Logging configuration model for YAML-based logging settings."""

from pydantic import BaseModel, Field, field_validator


class LoggingConfig(BaseModel):
    """Configuration for logging behavior.
    
    Attributes:
        log_level: Console log level (DEBUG, INFO, WARNING, ERROR, CRITICAL).
                   Can be overridden by VALIDATOR_DEBUG=1 env var.
        file_log_level: File log level, typically more verbose than console.
        max_size_mb: Maximum log file size in MB before rotation occurs.
        backup_count: Number of backup files to keep (e.g., validation.log.1, .2, etc.).
        enable_rotation: Whether to use rotating file handler (True) or simple file handler (False).
    """
    
    log_level: str = Field(
        default="INFO",
        description="Console log level (DEBUG, INFO, WARNING, ERROR, CRITICAL)"
    )
    file_log_level: str = Field(
        default="DEBUG",
        description="File log level, typically more verbose than console"
    )
    max_size_mb: int = Field(
        default=10,
        ge=1,
        le=100,
        description="Maximum log file size in MB before rotation"
    )
    backup_count: int = Field(
        default=5,
        ge=0,
        le=20,
        description="Number of backup log files to keep"
    )
    enable_rotation: bool = Field(
        default=True,
        description="Enable log file rotation (recommended for long-running processes)"
    )
    clear_on_start: bool = Field(
        default=True,
        description="Clear log file at start of each run (fresh logs per run)"
    )
    
    @field_validator("log_level", "file_log_level")
    @classmethod
    def validate_log_level(cls, v: str) -> str:
        """Validate that log level is a valid Python logging level."""
        valid_levels = {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
        upper_v = v.upper()
        if upper_v not in valid_levels:
            raise ValueError(
                f"Invalid log level '{v}'. Must be one of: {', '.join(sorted(valid_levels))}"
            )
        return upper_v
