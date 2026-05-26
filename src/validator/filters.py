"""Table and column filtering utilities."""

import fnmatch
import logging
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)


class FilterService:
    """Applies include/exclude filters to table and column lists with schema-specific support."""

    @staticmethod
    def filter_columns(
        columns: List[str],
        filtering_config: Dict[str, Any],
        schema: str,
        table: str
    ) -> List[str]:
        """Filter columns based on include/exclude configuration.
        
        Precedence: include_columns takes precedence over exclude_columns.
        If include_columns is specified for a table, only those columns are validated
        and exclude_columns is ignored for that table.
        
        Configuration format:
            filtering:
              SCHEMA_NAME:
                include_columns:
                  TABLE_NAME:
                    - COLUMN1
                    - "*NAME*"  # supports wildcards
                exclude_columns:
                  TABLE_NAME:
                    - COLUMN1
                    - "*_XML"  # supports wildcards
        
        Args:
            columns: List of column names to filter
            filtering_config: Filtering configuration dictionary
            schema: Schema name
            table: Table name
            
        Returns:
            Filtered list of column names
        """
        if not columns:
            return columns
        
        schema_upper = schema.upper()
        table_upper = table.upper()
        
        # Get schema-specific config
        schema_config = filtering_config.get(schema_upper, {})
        if not schema_config:
            # Try lowercase
            schema_config = filtering_config.get(schema, {})
        
        # =====================================================================
        # STEP 1: Check include_columns (takes precedence over exclude_columns)
        # =====================================================================
        include_columns_config = schema_config.get("include_columns", {})
        if include_columns_config:
            # Get table-specific inclusions
            include_patterns = include_columns_config.get(table_upper, [])
            if not include_patterns:
                # Try original case
                include_patterns = include_columns_config.get(table, [])
            
            if include_patterns:
                # Special case: "*" means all columns (same as not specifying include_columns)
                if "*" in include_patterns or ["*"] == include_patterns:
                    logger.debug(
                        "include_columns has '*' for %s.%s - returning all columns",
                        schema, table
                    )
                    return columns
                
                # Filter to only include matching columns
                result = []
                for col in columns:
                    for pattern in include_patterns:
                        if fnmatch.fnmatch(col.upper(), pattern.upper()):
                            result.append(col)
                            break
                
                logger.debug(
                    "include_columns filter applied for %s.%s: %d/%d columns included",
                    schema, table, len(result), len(columns)
                )
                
                # include_columns takes precedence - skip exclude_columns
                return result
        
        # =====================================================================
        # STEP 2: Apply exclude_columns (only if include_columns not specified)
        # =====================================================================
        exclude_columns_config = schema_config.get("exclude_columns", {})
        if not exclude_columns_config:
            return columns
        
        # Get table-specific exclusions
        exclude_patterns = exclude_columns_config.get(table_upper, [])
        if not exclude_patterns:
            # Try original case
            exclude_patterns = exclude_columns_config.get(table, [])
        
        if not exclude_patterns:
            return columns
        
        # Filter out excluded columns (with wildcard support)
        result = []
        for col in columns:
            excluded = False
            for pattern in exclude_patterns:
                if fnmatch.fnmatch(col.upper(), pattern.upper()):
                    excluded = True
                    break
            if not excluded:
                result.append(col)
        
        logger.debug(
            "exclude_columns filter applied for %s.%s: %d/%d columns remaining",
            schema, table, len(result), len(columns)
        )
        
        return result

    @staticmethod
    def filter_tables(
        all_tables: List[str],
        filtering_config: Dict[str, Any],
        schema: Optional[str] = None
    ) -> List[str]:
        """Filter tables based on configuration.
        
        Args:
            all_tables: List of table names to filter
            filtering_config: Filtering configuration dictionary
            schema: Current schema name (used for schema-specific filtering)
            
        Returns:
            Filtered list of table names
            
        Raises:
            ValueError: If invalid filter configuration detected
        """
        # Determine if using flat or schema-specific format
        has_flat_format = filtering_config.get("include_tables") is not None or \
                          filtering_config.get("exclude_tables") is not None
        
        if has_flat_format:
            # Flat format - applies same rules to all schemas
            include_tables = filtering_config.get("include_tables") or ["*"]
            exclude_tables = filtering_config.get("exclude_tables") or []
        elif schema and schema.upper() in filtering_config:
            # Schema-specific format - use schema's rules
            schema_config = filtering_config[schema.upper()]
            include_tables = schema_config.get("include_tables") or ["*"]
            exclude_tables = schema_config.get("exclude_tables") or []
        else:
            # No filters defined for this schema - include all tables
            include_tables = ["*"]
            exclude_tables = []
        
        # Apply filtering logic
        include_set = {t.upper() for t in include_tables}
        exclude_set = {t.upper() for t in exclude_tables}

        if "*" in include_set and "*" in exclude_set:
            raise ValueError('"*" cannot be present in both include_tables and exclude_tables')

        # Apply include filters (with wildcard support)
        if "*" in include_set or not include_set:
            filtered = all_tables
        else:
            # Support wildcards in include patterns
            filtered = []
            for table in all_tables:
                for pattern in include_tables:
                    if fnmatch.fnmatch(table.upper(), pattern.upper()):
                        filtered.append(table)
                        break

        # Apply exclude filters (with wildcard support)
        if "*" in exclude_set:
            return []
        
        result = []
        for table in filtered:
            excluded = False
            for pattern in exclude_tables:
                if fnmatch.fnmatch(table.upper(), pattern.upper()):
                    excluded = True
                    break
            if not excluded:
                result.append(table)
        
        return result
