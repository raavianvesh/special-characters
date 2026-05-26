"""Configuration loading utilities for Oracle Special Character Validator.

This module provides a compatibility layer that re-exports the modular configuration
classes from the config package for backward compatibility.
"""

# Re-export all config classes from the modular config package for backward compatibility
from .config import (
    AppConfig,
    ConfigLoader,
    ConfigurationError,
    DatabaseConfig,
    DryRunConfig,
    FilteringConfig,
    GrowthDetectionConfig,
    OutputConfig,
    PerformanceConfig,
    SamplingConfig,
    validate_column_filtering_config,
)

__all__ = [
    "ConfigLoader",
    "ConfigurationError",
    "AppConfig",
    "DatabaseConfig",
    "FilteringConfig",
    "PerformanceConfig",
    "DryRunConfig",
    "SamplingConfig",
    "OutputConfig",
    "GrowthDetectionConfig",
    "validate_column_filtering_config",
]
