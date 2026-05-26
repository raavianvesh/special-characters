"""
Scheduling Configuration Module.

This module defines Pydantic models for validation scheduling configuration,
including periodic validation intervals and row ordering configuration.

Supports three-level hierarchy for multi-database validation:
1. Database-level: scheduling.databases.DB_ALIAS.validation_interval
2. Schema-level: scheduling.databases.DB_ALIAS.schemas.SCHEMA.validation_interval
3. Table-level: scheduling.databases.DB_ALIAS.schemas.SCHEMA.tables.TABLE.validation_interval
4. Global default: scheduling.defaults.validation_interval

Example:
    interval_config = ValidationIntervalConfig(
        validation_interval="24h",
        ordering_column="ID"
    )
"""

import re
from typing import Any, Dict, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class ValidationIntervalConfig(BaseModel):
    """Configuration for validation scheduling intervals.
    
    Supports interval format: {N}[smhd]
    - s = seconds
    - m = minutes  
    - h = hours
    - d = days
    
    Examples:
    - "30s" = 30 seconds (minimum)
    - "5m" = 5 minutes
    - "24h" = 24 hours (default)
    - "7d" = 7 days
    - "30d" = 30 days (maximum)
    
    Attributes:
        validation_interval: Interval string in format {N}[smhd].
            Valid range: 1 minute (1m) to 30 days (30d). Default: 24h
    """
    
    validation_interval: str = Field(
        default="24h",
        description="Validation interval in format {N}[smhd] (min: 1m, max: 30d, default: 24h)",
    )
    
    @field_validator("validation_interval")
    @classmethod
    def validate_interval(cls, v: str) -> str:
        """Validate interval format and enforce min/max bounds.
        
        Args:
            v: Interval string in format {N}[smhd]
        
        Returns:
            Validated interval string
        
        Raises:
            ValueError: If format is invalid or bounds are exceeded
        """
        if not v or not v.strip():
            raise ValueError("validation_interval cannot be empty")
        
        # Parse format: {N}[smhd]
        match = re.match(r'^(\d+)([smhd])$', v.strip())
        if not match:
            raise ValueError(
                f"Invalid interval format '{v}'. "
                f"Expected format: {{N}}[smhd] (e.g., '30m', '24h', '7d')"
            )
        
        amount, unit = match.groups()
        amount = int(amount)
        
        # Convert to seconds
        unit_to_seconds = {'s': 1, 'm': 60, 'h': 3600, 'd': 86400}
        total_seconds = amount * unit_to_seconds[unit]
        
        # Enforce bounds: 1 minute (60s) to 30 days (2592000s)
        min_seconds = 60  # 1 minute
        max_seconds = 30 * 86400  # 30 days
        
        if total_seconds < min_seconds:
            raise ValueError(
                f"Interval '{v}' is too short. Minimum is 1 minute (1m). "
                f"Total seconds: {total_seconds}"
            )
        
        if total_seconds > max_seconds:
            raise ValueError(
                f"Interval '{v}' is too long. Maximum is 30 days (30d). "
                f"Total seconds: {total_seconds}"
            )
        
        return v
    
    def to_seconds(self) -> int:
        """Convert interval to seconds.
        
        Returns:
            Total seconds for this interval
        """
        match = re.match(r'^(\d+)([smhd])$', self.validation_interval.strip())
        if not match:
            raise ValueError(f"Invalid interval format: {self.validation_interval}")
        
        amount, unit = match.groups()
        amount = int(amount)
        unit_to_seconds = {'s': 1, 'm': 60, 'h': 3600, 'd': 86400}
        return amount * unit_to_seconds[unit]


class RowOrderingConfig(BaseModel):
    """Configuration for row ordering during validation.
    
    Supports ordering priority:
    1. ordering_column (explicit column for chronological sorting)
    2. Native primary keys (from database constraints)
    3. Configured primary_key_columns (from config)
    4. Natural Oracle order (ROWID, fallback with warning)
    
    Attributes:
        ordering_column: Optional column name for chronological row ordering.
            Used for sorting rows from oldest to newest when no natural ordering exists.
    """
    
    ordering_column: Optional[str] = Field(
        default=None,
        description="Optional column name for chronological row ordering (e.g., 'CREATED_DT', 'ID')",
    )
    
    @field_validator("ordering_column")
    @classmethod
    def validate_ordering_column(cls, v: Optional[str]) -> Optional[str]:
        """Validate ordering column name format.
        
        Args:
            v: Column name or None
        
        Returns:
            Validated column name or None
        
        Raises:
            ValueError: If column name format is invalid
        """
        if v is None:
            return v
        
        if not v or not v.strip():
            raise ValueError("ordering_column cannot be empty string")
        
        # Basic validation: column names should be alphanumeric with underscores
        if not re.match(r'^[a-zA-Z_][a-zA-Z0-9_]*$', v.strip()):
            raise ValueError(
                f"Invalid ordering_column name '{v}'. "
                f"Column names must start with letter or underscore, "
                f"followed by alphanumeric or underscore characters."
            )
        
        return v.strip()


class SchedulingConfig(BaseModel):
    """Complete scheduling configuration for validation with multi-database support.
    
    Supports three-level hierarchy:
    - Database-level: defaults.validation_interval or databases[DB].validation_interval
    - Schema-level: databases[DB].schemas[SCHEMA].validation_interval
    - Table-level: databases[DB].schemas[SCHEMA].tables[TABLE].validation_interval
    
    Cascade priority (highest to lowest):
    1. Table-level validation_interval/enabled
    2. Schema-level validation_interval/enabled
    3. Database-level validation_interval/enabled
    4. Global default validation_interval/enabled
    
    Backward Compatibility:
    - Old flat format (scheduling.schemas[SCHEMA]) auto-migrates to nested format
    - Auto-migration wraps old schemas under 'default_database' alias
    """
    
    model_config = ConfigDict(validate_assignment=True, extra="allow")
    
    defaults: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Global defaults for all databases"
    )
    
    databases: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description="Multi-database scheduling configuration"
    )
    
    schemas: Optional[Dict[str, Dict[str, Any]]] = Field(
        default=None,
        description="Legacy flat format (auto-migrated to nested format)"
    )
    
    interval: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Legacy interval configuration (backward compatibility)"
    )
    
    ordering: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Row ordering configuration"
    )
    
    config_watcher: Optional[Dict[str, Any]] = Field(
        default=None,
        description="Config file watcher settings"
    )
    
    @model_validator(mode="before")
    @classmethod
    def migrate_flat_to_nested(cls, data: Any) -> Any:  # type: ignore[override]
        """Auto-migrate old flat scheduling.schemas to nested databases format.
        
        If 'schemas' exists without 'databases', wraps schemas into 'default_database'
        alias for backward compatibility.
        """
        if not isinstance(data, dict):
            return data
        
        has_schemas = bool(data.get("schemas"))
        has_databases = bool(data.get("databases"))
        
        # Only migrate if old format detected (has schemas but not databases)
        if has_schemas and not has_databases:
            schemas = data.get("schemas", {})
            data["databases"] = {
                "default_database": {
                    "schemas": schemas
                }
            }
            # Keep schemas for backward compatibility reference but not actively used
        
        return data
