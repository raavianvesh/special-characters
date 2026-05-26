from typing import Any, Dict, List, Optional, Union
from pydantic import BaseModel, model_validator

from .database_config import DatabaseConfig
from .filtering_config import FilteringConfig
from .performance_config import PerformanceConfig
from .dryrun_config import DryRunConfig
from .output_config import OutputConfig
from .column_type_config import ColumnTypeDefinition, ClassificationConfig
from .logging_config import LoggingConfig
from .dashboard_config import DashboardConfig
from .performance_tuning_config import PerformanceTuningConfig
from .display_config import DisplayConfig
from .retry_policy_config import RetryPolicyConfig
from .scheduling_config import SchedulingConfig


class GrowthDetectionConfig(BaseModel):
    """Configuration for growth detection during resume operations."""
    enabled: bool = True
    max_tables_to_check: int = 100
    timeout_seconds: int = 300
    per_table_timeout_seconds: int = 30


class RowOrderingConfig(BaseModel):
    """Configuration for row ordering per schema.
    
    Specifies fallback column names for chronological row ordering
    when processing tables during validation.
    """
    ordering_columns: Optional[List[str]] = None


class AppConfig(BaseModel):
    database: DatabaseConfig
    filtering: Optional[FilteringConfig] = None
    performance: PerformanceConfig = PerformanceConfig()
    dry_run: DryRunConfig = DryRunConfig()
    row_ordering: Optional[Dict[str, RowOrderingConfig]] = None
    output: OutputConfig = OutputConfig()
    growth_detection: GrowthDetectionConfig = GrowthDetectionConfig()
    dashboard: DashboardConfig = DashboardConfig()
    performance_tuning: PerformanceTuningConfig = PerformanceTuningConfig()
    display: DisplayConfig = DisplayConfig()
    retry_policy: RetryPolicyConfig = RetryPolicyConfig()
    scheduling: SchedulingConfig = SchedulingConfig()
    
    # Column-type validation configuration
    column_types: Optional[Dict[str, ColumnTypeDefinition]] = None
    classification_patterns: Optional[Dict[str, List[str]]] = None
    classification_exclude_patterns: Optional[Dict[str, List[str]]] = None  # Dict of type -> exclude patterns
    # Supports nested structure (recommended):
    #   SCHEMA:
    #     TABLE_NAME:
    #       COLUMN_NAME: type
    # Or flat structure (alternative):
    #   "SCHEMA.TABLE.COLUMN": type
    column_classifications: Optional[Dict[str, Any]] = None
    classification: Optional[ClassificationConfig] = None
    
    # Primary key column mappings for tables without PRIMARY KEY constraints
    # Supports nested structure (recommended):
    #   SCHEMA:
    #     TABLE_NAME: ["COL1", "COL2"]  or  "COL1"
    # Or flat structure (alternative):
    #   "SCHEMA.TABLE_NAME": ["COL1", "COL2"]  or  "COL1"
    primary_key_columns: Optional[Dict[str, Union[str, List[str], Dict]]] = None
    
    # Logging configuration
    logging: LoggingConfig = LoggingConfig()

    @model_validator(mode="after")
    def set_default_filtering(self):  # type: ignore[override]
        if self.filtering is None:
            self.filtering = FilteringConfig()
        return self
    
    @model_validator(mode="after")
    def ensure_validation_mode_configured(self):  # type: ignore[override]
        """Ensure column_types validation is properly configured.
        
        Raises:
            ValueError: If column_types is not configured.
        """
        has_column_types = self.column_types is not None and len(self.column_types) > 0
        
        if not has_column_types:
            raise ValueError(
                "Configuration error: 'column_types' section is required.\n"
                "Please provide the 'column_types' section with character sets for each field type.\n\n"
                "Example:\n"
                "  column_types:\n"
                "    superset:\n"
                "      allowed_characters: 'A-Za-z0-9 .,-'"
            )
        return self