from fnmatch import fnmatch
from typing import Any, Dict, List, Optional, Union

from pydantic import BaseModel, ConfigDict, model_validator


class ConfigurationError(Exception):
    """Raised when configuration validation fails."""
    pass


def _parse_list_field(value: Any) -> Optional[List[str]]:
    """Parse a filter field value into a list of strings.
    
    Handles multiple input formats for flexibility in YAML configuration.
    """
    if value is None:
        return None
    if isinstance(value, list):
        return [str(v).strip() for v in value]
    if isinstance(value, str):
        if "," in value:
            return [v.strip() for v in value.split(",") if v.strip()]
        return [value.strip()]
    return None


def validate_column_filtering_config(
    include_tables: List[str],
    exclude_tables: List[str],
    include_columns: Dict[str, List[str]],
    exclude_columns: Dict[str, List[str]],
    schema: Optional[str] = None
) -> List[str]:
    """Validate that column filtering config is consistent with table filtering.
    
    Tables referenced in include_columns/exclude_columns must:
    1. Be in include_tables (if include_tables is specified and not "*")
    2. NOT match any exclude_tables patterns
    
    Args:
        include_tables: List of table inclusion patterns
        exclude_tables: List of table exclusion patterns
        include_columns: Dict of table -> column inclusion patterns
        exclude_columns: Dict of table -> column exclusion patterns
        schema: Optional schema name for error messages
    
    Returns:
        List of validation error messages (empty if valid)
    """
    errors = []
    schema_prefix = f"[{schema}] " if schema else ""
    
    # Default to ["*"] if include_tables not specified
    include_set = set(include_tables) if include_tables else {"*"}
    exclude_list = exclude_tables or []
    
    # Combine all tables referenced in column filtering
    column_filter_tables = set(include_columns.keys()) | set(exclude_columns.keys())
    
    for table_name in column_filter_tables:
        table_upper = table_name.upper()
        
        # Check 1: Table should be in include_tables (if specified and not "*")
        if "*" not in include_set:
            table_in_include = False
            for pattern in include_set:
                if fnmatch(table_upper, pattern.upper()):
                    table_in_include = True
                    break
            
            if not table_in_include:
                filter_type = "include_columns" if table_name in include_columns else "exclude_columns"
                errors.append(
                    f"{schema_prefix}Table '{table_name}' has {filter_type} defined but is not in include_tables. "
                    f"Add '{table_name}' to include_tables or remove the column filtering."
                )
        
        # Check 2: Table should NOT match any exclude_tables pattern
        for pattern in exclude_list:
            if fnmatch(table_upper, pattern.upper()):
                filter_type = "include_columns" if table_name in include_columns else "exclude_columns"
                errors.append(
                    f"{schema_prefix}Table '{table_name}' has {filter_type} defined but matches "
                    f"exclude_tables pattern '{pattern}'. Remove from exclude_tables or remove the column filtering."
                )
                break
    
    return errors


class FilteringConfig(BaseModel):
    model_config = ConfigDict(extra="allow")
    
    include_tables: Optional[List[str]] = None
    exclude_tables: Optional[List[str]] = None
    timeout_override_seconds: Optional[int] = None
    table_timeouts: Optional[Dict[str, int]] = None

    @model_validator(mode="before")
    @classmethod
    def parse_filtering_config(cls, data: Any) -> Any:  # type: ignore[override]
        if not isinstance(data, dict):
            return data

        has_flat_format = "include_tables" in data or "exclude_tables" in data
        if has_flat_format:
            if "include_tables" in data:
                data["include_tables"] = _parse_list_field(data["include_tables"])
            if "exclude_tables" in data:
                data["exclude_tables"] = _parse_list_field(data["exclude_tables"])
            
            # Validate column filtering consistency at startup
            include_columns = data.get("include_columns", {})
            exclude_columns = data.get("exclude_columns", {})
            if include_columns or exclude_columns:
                errors = validate_column_filtering_config(
                    data.get("include_tables", []),
                    data.get("exclude_tables", []),
                    include_columns,
                    exclude_columns
                )
                if errors:
                    raise ConfigurationError(
                        "Column filtering configuration errors:\n" + "\n".join(f"  - {e}" for e in errors)
                    )
        else:
            for key, value in data.items():
                if isinstance(value, dict):
                    if "include_tables" in value:
                        value["include_tables"] = _parse_list_field(value["include_tables"])
                    if "exclude_tables" in value:
                        value["exclude_tables"] = _parse_list_field(value["exclude_tables"])
                    if "exclude_tables" not in value:
                        value["exclude_tables"] = []
                    
                    # Validate column filtering consistency for each schema
                    include_columns = value.get("include_columns", {})
                    exclude_columns = value.get("exclude_columns", {})
                    if include_columns or exclude_columns:
                        errors = validate_column_filtering_config(
                            value.get("include_tables", []),
                            value.get("exclude_tables", []),
                            include_columns,
                            exclude_columns,
                            schema=key
                        )
                        if errors:
                            raise ConfigurationError(
                                f"Column filtering configuration errors for schema {key}:\n" + 
                                "\n".join(f"  - {e}" for e in errors)
                            )
        return data