import logging
import os
import re
from pathlib import Path
from typing import Any, Dict

import yaml
from pydantic import ValidationError

from .app_config import AppConfig
from ..error_handler import ErrorHandler
from ..config_validator import ConfigValidator
from ..config_migration import get_global_migration_manager


class DuplicateKeyError(ValueError):
    """Raised when duplicate keys are detected in YAML configuration."""
    pass


class SafeYAMLLoader(yaml.SafeLoader):
    """Custom YAML loader that detects duplicate keys."""
    pass


def _construct_mapping(loader: Any, node: Any) -> Dict:
    """Construct mapping and detect duplicate keys."""
    loader.flatten_mapping(node)
    pairs = loader.construct_pairs(node, deep=False)
    mapping = {}
    for key, value in pairs:
        if key in mapping:
            raise DuplicateKeyError(f"Duplicate key '{key}' found at line {node.start_mark.line + 1}")
        mapping[key] = value
    return mapping


SafeYAMLLoader.add_constructor(
    yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG,
    _construct_mapping
)


class ConfigLoader:
    """Loads and validates YAML configuration with optional env overrides."""

    def __init__(self, base_dir_or_config_file: Path) -> None:
        """Initialize ConfigLoader with either a base directory or config file path.
        
        Args:
            base_dir_or_config_file: Either a Path to the project root directory (will look for db_config.yaml)
                                   or a Path to the db_config.yaml file directly.
        """
        path = Path(base_dir_or_config_file) if not isinstance(base_dir_or_config_file, Path) else base_dir_or_config_file
        
        # Check if this is a config file (ends with .yaml or .yml) or a directory
        if path.suffix in ('.yaml', '.yml'):
            # Direct config file path provided
            self.base_dir = path.parent
            self.config_file_path = path
        else:
            # Directory path provided (legacy behavior)
            self.base_dir = path
            self.config_file_path = None
        
        self.logger = logging.getLogger(__name__)
        self.logger.debug("ConfigLoader initialized with base_dir: %s", self.base_dir)

    def _resolve_config_path(self) -> Path:
        """Resolve config file path.
        
        If config file path was provided directly in __init__, use it.
        Otherwise, look for db_config.yaml in the base directory.
        In non-interactive mode (no TTY), fail fast instead of prompting.
        """
        # If config file was provided directly, use it
        if self.config_file_path:
            if self.config_file_path.exists():
                self.logger.debug("Using direct config file path: %s", self.config_file_path)
                return self.config_file_path
            else:
                raise FileNotFoundError(f"Configuration file not found: {self.config_file_path}")
        
        # Otherwise, look for db_config.yaml in base_dir
        config_path = self.base_dir / "db_config.yaml"
        if config_path.exists():
            self.logger.debug("Found config file at: %s", config_path)
            return config_path

        self.logger.debug("db_config.yaml not found at: %s", config_path)
        
        # Check if running in interactive mode (has TTY)
        import sys
        if not sys.stdin.isatty():
            # Non-interactive mode - fail fast without prompting
            self.logger.error("Configuration file 'db_config.yaml' not found and running in non-interactive mode")
            raise FileNotFoundError("Configuration file 'db_config.yaml' not found. Please create the configuration file.")
        
        # Interactive mode - prompt user
        print("ERROR: Configuration file 'db_config.yaml' not found")
        print("=" * 70)
        print("\nThe application requires a YAML configuration file to run.")
        print("\nOptions:")
        print("  1. Create 'db_config.yaml' with your database settings")
        print("\n  2. Provide an alternative configuration file name")
        print("=" * 70)

        user_input = input("\nEnter alternative config filename (or press Enter to exit): ").strip()
        if not user_input:
            print("\nExiting. Please create 'db_config.yaml' and try again.")
            raise FileNotFoundError("Configuration file db_config.yaml not found. Please create the configuration file.")

        alt_path = self.base_dir / user_input
        if not alt_path.exists():
            print(f"\nERROR: Configuration file '{user_input}' not found.")
            print("Exiting. Please ensure the file exists and try again.")
            self.logger.debug("Alternative config path not found: %s", alt_path)
            raise FileNotFoundError(f"Configuration file '{user_input}' not found.")

        print(f"\nUsing configuration file: {user_input}")
        self.logger.debug("Using alternative config file at: %s", alt_path)
        return alt_path

    def _apply_env_overrides(self, config: Dict[str, Any]) -> Dict[str, Any]:
        db_cfg = config.get("database", {}) if config else {}
        try:
            env_overrides = {
                "username": os.getenv("VALIDATOR_DB_USERNAME"),
                "password": os.getenv("VALIDATOR_DB_PASSWORD"),
                "connection_string": os.getenv("VALIDATOR_DB_CONNECTION"),
            }
        except (AttributeError, TypeError):
            # Fallback if os.getenv fails for any reason
            env_overrides = {
                "username": None,
                "password": None,
                "connection_string": None,
            }
        overridden_keys = []
        for key, value in env_overrides.items():
            if value:
                db_cfg[key] = value
                overridden_keys.append(key)
        if overridden_keys:
            self.logger.debug("Applied env overrides for keys: %s", overridden_keys)
        config["database"] = db_cfg
        return config

    def _expand_env_variables(self, obj: Any) -> Any:
        """Recursively expand ${env:VARIABLE_NAME} syntax in configuration.
        
        Supports nested dictionaries and lists. Replaces ${env:VAR_NAME} with
        environment variable values. Raises ValueError if variable not found.
        
        Args:
            obj: Configuration object (dict, list, or scalar)
        
        Raises:
            ValueError: If referenced environment variable doesn't exist

        Example:
            >>> os.environ['DB_PASS'] = 'secret123'
            >>> config = {'password': '${env:DB_PASS}'}
            >>> loader._expand_env_variables(config)
            {'password': 'secret123'}
        """
        if isinstance(obj, dict):
            result = {}
            for key, value in obj.items():
                result[key] = self._expand_env_variables(value)
            return result
        elif isinstance(obj, list):
            return [self._expand_env_variables(item) for item in obj]
        elif isinstance(obj, str):
            # Pattern: ${env:VARIABLE_NAME}
            pattern = r'\$\{env:([A-Za-z_][A-Za-z0-9_]*)\}'
            
            def replace_env(match: re.Match) -> str:
                var_name = match.group(1)
                try:
                    if var_name not in os.environ:
                        raise ValueError(
                            f"Environment variable '{var_name}' referenced in config but not found. "
                            f"Please set: export {var_name}=<value>"
                        )
                    return os.environ[var_name]
                except (AttributeError, TypeError) as e:
                    raise ValueError(
                        f"Error accessing environment variable '{var_name}': {e}"
                    ) from e
            
            try:
                expanded = re.sub(pattern, replace_env, obj)
                if expanded != obj:
                    self.logger.debug("Expanded env variables in config value")
                return expanded
            except ValueError as e:
                self.logger.error("Failed to expand environment variables: %s", e)
                raise
        else:
            # For non-string types (int, bool, None, etc.), return as-is
            return obj

    def _validate_column_classifications(self, config: Dict[str, Any]) -> None:
        """Validate that column classifications reference valid schemas/tables.
        
        Checks that every table in column_classifications:
        1. References a schema that exists in filtering
        2. Exists in that schema's include_tables
        3. Is NOT in that schema's exclude_tables
        4. Schema is listed in database.schema (master schema list)
        
        Raises ValueError if ANY of these checks fail.
        
        Args:
            config: Configuration dictionary containing filtering and column_classifications.
        
        Raises:
            ValueError: If classifications reference undefined/excluded schemas or tables.
        """
        filtering = config.get("filtering", {})
        classifications = config.get("column_classifications", {})
        db_schemas = set(config.get("database", {}).get("schemas", []))
        
        if not classifications:
            self.logger.debug("No column classifications found, skipping validation")
            return
        
        undefined_schemas = []
        orphaned_tables = []
        excluded_tables = []
        unlisted_schemas = []
        normalize_case = config.get("classification", {}).get("normalize_case", True)
        
        # Get all schemas that have filtering configured
        filtering_schemas = set(filtering.keys()) if filtering else set()
        
        if not filtering_schemas:
            raise ValueError(
                "column_classifications is configured but filtering has no schemas. "
                "Define schemas in filtering section first."
            )
        
        for schema_name, schema_classifications in classifications.items():
            if not isinstance(schema_classifications, dict):
                continue
            
            # CHECK 1: Schema must be listed in database.schema
            if schema_name not in db_schemas:
                unlisted_schemas.append(schema_name)
                continue
            
            # CHECK 2: Schema must exist in filtering
            if schema_name not in filtering_schemas:
                undefined_schemas.append(schema_name)
                continue
            
            # Get include_tables and exclude_tables for this schema
            schema_filtering = filtering.get(schema_name, {})
            include_tables = schema_filtering.get("include_tables", [])
            exclude_tables_list = schema_filtering.get("exclude_tables", [])
            
            # If include_tables is empty, NO tables are included - all classifications are orphaned
            if not include_tables:
                for table_name in schema_classifications.keys():
                    orphaned_tables.append(f"{schema_name}.{table_name}")
                continue
            
            # When include_tables is ["*"], we can't validate which tables exist
            # But we MUST still check against exclude_tables
            is_wildcard_include = include_tables == ["*"]
            
            if is_wildcard_include:
                # With wildcard, only check exclude_tables
                excluded_tables_set = set(
                    t.upper() if normalize_case else t 
                    for t in exclude_tables_list
                )
                
                for table_name in schema_classifications.keys():
                    normalized_table = table_name.upper() if normalize_case else table_name
                    
                    if normalized_table in excluded_tables_set:
                        excluded_tables.append(f"{schema_name}.{table_name}")
                
                # Skip further validation for this schema (can't validate without database query)
                self.logger.debug("Schema '%s' has wildcard include_tables, validating only against exclude_tables", schema_name)
                continue
            
            # For non-wildcard include_tables, validate both include and exclude
            included_tables_set = set(
                t.upper() if normalize_case else t 
                for t in include_tables
            )
            excluded_tables_set = set(
                t.upper() if normalize_case else t 
                for t in exclude_tables_list
            )
            
            # CHECK 3: Each classified table must be in include_tables AND not in exclude_tables
            for table_name in schema_classifications.keys():
                normalized_table = table_name.upper() if normalize_case else table_name
                
                # Check if excluded (higher priority - report excluded first)
                if normalized_table in excluded_tables_set:
                    excluded_tables.append(f"{schema_name}.{table_name}")
                # Check if not included
                elif normalized_table not in included_tables_set:
                    orphaned_tables.append(f"{schema_name}.{table_name}")
        
        # FAIL on unlisted schemas (not in database.schema)
        if unlisted_schemas:
            raise ValueError(
                f"Column classifications reference schemas not in database.schema: {', '.join(unlisted_schemas)}. "
                f"Add these schemas to database.schema list first."
            )
        
        # FAIL on undefined schemas
        if undefined_schemas:
            raise ValueError(
                f"Column classifications reference undefined schemas (not in filtering): {', '.join(undefined_schemas)}. "
                f"Available schemas: {', '.join(sorted(filtering_schemas))}"
            )
        
        # FAIL on excluded tables
        if excluded_tables:
            raise ValueError(
                f"Column classifications contain tables that are explicitly excluded: {', '.join(excluded_tables)}. "
                f"Remove these from column_classifications or remove them from the corresponding exclude_tables list."
            )
        
        # FAIL on orphaned tables
        if orphaned_tables:
            raise ValueError(
                f"Column classifications contain tables not in their schema's include_tables: {', '.join(orphaned_tables)}. "
                f"Remove these classifications from column_classifications or add them to the corresponding include_tables list."
            )
        
        self.logger.debug("Column classification validation passed: all schemas and tables are properly configured")
        
        for schema_name, schema_classifications in classifications.items():
            if not isinstance(schema_classifications, dict):
                continue
            
            # Log each schema's classifications (informational only, validation already done above)
            self.logger.debug("Schema '%s' has %d classified tables", schema_name, len(schema_classifications))

    def _validate_exclude_columns(self, config: Dict[str, Any]) -> None:
        """Validate that exclude_columns only references tables in include_tables.
        
        Checks that every table in exclude_columns:
        1. References a schema that exists in filtering
        2. Exists in that schema's include_tables
        3. Is NOT in that schema's exclude_tables
        4. Schema is listed in database.schema (master schema list)
        
        Raises ValueError if ANY of these checks fail.
        
        Args:
            config: Configuration dictionary containing filtering and exclude_columns.
        
        Raises:
            ValueError: If exclude_columns reference undefined/excluded schemas or tables.
        """
        filtering = config.get("filtering", {})
        db_schemas = set(config.get("database", {}).get("schemas", []))
        
        if not filtering:
            self.logger.debug("No exclude_columns found, skipping validation")
            return
        
        undefined_schemas = []
        orphaned_tables = []
        excluded_tables = []
        unlisted_schemas = []
        normalize_case = config.get("classification", {}).get("normalize_case", True)
        
        # Get all schemas that have filtering configured
        filtering_schemas = set(filtering.keys()) if filtering else set()
        
        for schema_name, schema_filtering in filtering.items():
            if not isinstance(schema_filtering, dict):
                continue
            
            exclude_columns_config = schema_filtering.get("exclude_columns", {})
            if not exclude_columns_config:
                # No exclude_columns for this schema
                continue
            
            # CHECK 1: Schema must be listed in database.schema
            if schema_name not in db_schemas:
                unlisted_schemas.append(schema_name)
                continue
            
            # Get include_tables and exclude_tables for this schema
            include_tables = schema_filtering.get("include_tables", [])
            exclude_tables_list = schema_filtering.get("exclude_tables", [])
            
            # If include_tables is empty, NO tables are included - all exclude_columns are orphaned
            if not include_tables:
                for table_name in exclude_columns_config.keys():
                    orphaned_tables.append(f"{schema_name}.{table_name}")
                continue
            
            # When include_tables is ["*"], we can't validate which tables exist
            # But we MUST still check against exclude_tables
            is_wildcard_include = include_tables == ["*"]
            
            if is_wildcard_include:
                # With wildcard, only check exclude_tables
                excluded_tables_set = set(
                    t.upper() if normalize_case else t 
                    for t in exclude_tables_list
                )
                
                for table_name in exclude_columns_config.keys():
                    normalized_table = table_name.upper() if normalize_case else table_name
                    
                    if normalized_table in excluded_tables_set:
                        excluded_tables.append(f"{schema_name}.{table_name}")
                
                # Skip further validation for this schema (can't validate without database query)
                self.logger.debug(
                    "Schema '%s' has wildcard include_tables, validating exclude_columns only against exclude_tables",
                    schema_name
                )
                continue
            
            # For non-wildcard include_tables, validate both include and exclude
            included_tables_set = set(
                t.upper() if normalize_case else t 
                for t in include_tables
            )
            excluded_tables_set = set(
                t.upper() if normalize_case else t 
                for t in exclude_tables_list
            )
            
            # CHECK 3: Each table in exclude_columns must be in include_tables AND not in exclude_tables
            for table_name in exclude_columns_config.keys():
                normalized_table = table_name.upper() if normalize_case else table_name
                
                # Check if excluded (higher priority - report excluded first)
                if normalized_table in excluded_tables_set:
                    excluded_tables.append(f"{schema_name}.{table_name}")
                # Check if not included
                elif normalized_table not in included_tables_set:
                    orphaned_tables.append(f"{schema_name}.{table_name}")
        
        # FAIL on unlisted schemas (not in database.schema)
        if unlisted_schemas:
            raise ValueError(
                f"exclude_columns reference schemas not in database.schema: {', '.join(unlisted_schemas)}. "
                f"Add these schemas to database.schema list first."
            )
        
        # FAIL on excluded tables
        if excluded_tables:
            raise ValueError(
                f"exclude_columns contain tables that are explicitly excluded: {', '.join(excluded_tables)}. "
                f"Remove these from exclude_columns or remove them from the corresponding exclude_tables list."
            )
        
        # FAIL on orphaned tables
        if orphaned_tables:
            raise ValueError(
                f"exclude_columns contain tables not in their schema's include_tables: {', '.join(orphaned_tables)}. "
                f"Remove these from exclude_columns or add them to the corresponding include_tables list."
            )
        
        self.logger.debug("exclude_columns validation passed: all tables are properly configured")

    def _validate_growth_detection_and_scheduling(self, config: Dict[str, Any]) -> None:
        """Validate that if growth_detection is disabled, scheduling is also disabled.
        
        Growth detection and scheduling are related:
        - Growth detection handles resume-from-checkpoint scenarios
        - Scheduling runs periodic validations that may need to resume on next run
        
        If growth detection is disabled, the application cannot safely handle
        resumed validations, making scheduled periodic runs problematic.
        
        Raises ValueError if growth_detection is disabled but scheduling is enabled.
        
        Args:
            config: Configuration dictionary containing growth_detection and scheduling.
        
        Raises:
            ValueError: If growth_detection is disabled but scheduling is configured/enabled.
        """
        growth_config = config.get("growth_detection", {})
        scheduling = config.get("scheduling", {})
        
        growth_detection_enabled = growth_config.get("enabled", True)
        
        # Check if scheduling is configured
        has_scheduling = bool(scheduling)
        has_scheduled_jobs = False
        
        if has_scheduling:
            # Check if any schemas are scheduled (flat format)
            scheduled_schemas = scheduling.get("schemas", {})
            has_scheduled_jobs = bool(scheduled_schemas)
            
            # Also check if any databases are scheduled (nested format)
            scheduled_databases = scheduling.get("databases", {})
            if not has_scheduled_jobs and scheduled_databases:
                has_scheduled_jobs = bool(scheduled_databases)
        
        # FAIL if growth_detection is disabled but scheduling is configured
        if not growth_detection_enabled and has_scheduled_jobs:
            raise ValueError(
                "Configuration conflict: growth_detection is disabled but scheduling is configured. "
                "Periodic scheduled validations require growth_detection to be enabled for safe resume-from-checkpoint handling. "
                "Either: (1) Enable growth_detection, or (2) Remove all schemas/databases from scheduling configuration."
            )
        
        self.logger.debug("Growth detection and scheduling validation passed")

    def _validate_primary_key_columns(self, config: Dict[str, Any]) -> None:
        """Validate that primary_key_columns reference valid schemas/tables in include_tables.
        
        Checks that every table in primary_key_columns:
        1. References a schema that exists in filtering
        2. Exists in that schema's include_tables
        3. Is NOT in that schema's exclude_tables
        4. Schema is listed in database.schema (master schema list)
        
        Raises ValueError if ANY of these checks fail.
        
        Args:
            config: Configuration dictionary containing filtering and primary_key_columns.
        
        Raises:
            ValueError: If primary_key_columns reference undefined/excluded schemas or tables.
        """
        filtering = config.get("filtering", {})
        pk_columns = config.get("primary_key_columns", {})
        db_schemas = set(config.get("database", {}).get("schemas", []))
        
        if not pk_columns:
            self.logger.debug("No primary_key_columns found, skipping validation")
            return
        
        undefined_schemas = []
        orphaned_tables = []
        excluded_tables = []
        unlisted_schemas = []
        normalize_case = config.get("classification", {}).get("normalize_case", True)
        
        # Get all schemas that have filtering configured
        filtering_schemas = set(filtering.keys()) if filtering else set()
        
        if not filtering_schemas:
            raise ValueError(
                "primary_key_columns is configured but filtering has no schemas. "
                "Define schemas in filtering section first."
            )
        
        for schema_name, schema_pk_config in pk_columns.items():
            if not isinstance(schema_pk_config, dict):
                continue
            
            # CHECK 1: Schema must be listed in database.schema
            if schema_name not in db_schemas:
                unlisted_schemas.append(schema_name)
                continue
            
            # CHECK 2: Schema must exist in filtering
            if schema_name not in filtering_schemas:
                undefined_schemas.append(schema_name)
                continue
            
            # Get include_tables and exclude_tables for this schema
            schema_filtering = filtering.get(schema_name, {})
            include_tables = schema_filtering.get("include_tables", [])
            exclude_tables_list = schema_filtering.get("exclude_tables", [])
            
            # If include_tables is empty, NO tables are included - all PK configs are orphaned
            if not include_tables:
                for table_name in schema_pk_config.keys():
                    orphaned_tables.append(f"{schema_name}.{table_name}")
                continue
            
            # When include_tables is ["*"], we can't validate which tables exist
            # But we MUST still check against exclude_tables
            is_wildcard_include = include_tables == ["*"]
            
            if is_wildcard_include:
                # With wildcard, only check exclude_tables
                excluded_tables_set = set(
                    t.upper() if normalize_case else t 
                    for t in exclude_tables_list
                )
                
                for table_name in schema_pk_config.keys():
                    normalized_table = table_name.upper() if normalize_case else table_name
                    
                    if normalized_table in excluded_tables_set:
                        excluded_tables.append(f"{schema_name}.{table_name}")
                
                # Skip further validation for this schema (can't validate without database query)
                self.logger.debug("Schema '%s' has wildcard include_tables, validating only against exclude_tables", schema_name)
                continue
            
            # For non-wildcard include_tables, validate both include and exclude
            included_tables_set = set(
                t.upper() if normalize_case else t 
                for t in include_tables
            )
            excluded_tables_set = set(
                t.upper() if normalize_case else t 
                for t in exclude_tables_list
            )
            
            # CHECK 3: Each PK table must be in include_tables AND not in exclude_tables
            for table_name in schema_pk_config.keys():
                normalized_table = table_name.upper() if normalize_case else table_name
                
                # Check if excluded (higher priority - report excluded first)
                if normalized_table in excluded_tables_set:
                    excluded_tables.append(f"{schema_name}.{table_name}")
                # Check if not included
                elif normalized_table not in included_tables_set:
                    orphaned_tables.append(f"{schema_name}.{table_name}")
        
        # FAIL on unlisted schemas (not in database.schema)
        if unlisted_schemas:
            raise ValueError(
                f"primary_key_columns reference schemas not in database.schema: {', '.join(unlisted_schemas)}. "
                f"Add these schemas to database.schema list first."
            )
        
        # FAIL on undefined schemas
        if undefined_schemas:
            raise ValueError(
                f"primary_key_columns reference undefined schemas (not in filtering): {', '.join(undefined_schemas)}. "
                f"Available schemas: {', '.join(sorted(filtering_schemas))}"
            )
        
        # FAIL on excluded tables
        if excluded_tables:
            raise ValueError(
                f"primary_key_columns contain tables that are explicitly excluded: {', '.join(excluded_tables)}. "
                f"Remove these from primary_key_columns or remove them from the corresponding exclude_tables list."
            )
        
        # FAIL on orphaned tables
        if orphaned_tables:
            raise ValueError(
                f"primary_key_columns contain tables not in their schema's include_tables: {', '.join(orphaned_tables)}. "
                f"Remove these from primary_key_columns or add them to the corresponding include_tables list."
            )
        
        self.logger.debug("Primary key columns validation passed: all schemas and tables are properly configured")

    def _validate_scheduling(self, config: Dict[str, Any]) -> None:
        """Validate that scheduling only references tables in include_tables.
        
        Checks both old flat format (scheduling.schemas) and new nested format (scheduling.databases).
        For backward compatibility, only validates the format actually in use.
        
        Validates table-level scheduling against include_tables and exclude_tables.
        
        Checks that every schema in scheduling.schemas (old format):
        1. References a schema that exists in filtering
        2. Is listed in database.schema (master schema list)
        3. Each table references valid tables (in include_tables, not in exclude_tables)
        
        Raises ValueError if ANY of these checks fail.
        
        Args:
            config: Configuration dictionary containing filtering and scheduling.
        
        Raises:
            ValueError: If scheduling references undefined schemas or invalid tables.
        """
        filtering = config.get("filtering", {})
        scheduling = config.get("scheduling", {})
        db_schemas = set(config.get("database", {}).get("schemas", []))
        
        # Scheduling is optional
        if not scheduling:
            self.logger.debug("No scheduling configuration found, skipping validation")
            return
        
        # Check if using new nested format (databases) or old flat format (schemas)
        has_nested = bool(scheduling.get("databases"))
        has_flat = bool(scheduling.get("schemas"))
        
        # If using new nested format, skip old format validation
        if has_nested and not has_flat:
            self.logger.debug("New nested scheduling format detected, skipping legacy flat format validation")
            return
        
        # Validate old flat format (scheduling.schemas)
        if has_flat:
            self.logger.debug("Old flat scheduling format detected - validating table-level scheduling")
            self._validate_scheduling_tables(
                scheduling.get("schemas", {}),
                filtering,
                db_schemas,
                is_nested=False
            )
            return
    
    def _validate_scheduling_tables(
        self,
        scheduling_schemas: Dict[str, Any],
        filtering: Dict[str, Any],
        db_schemas: set,
        is_nested: bool = False
    ) -> None:
        """Validate table-level scheduling configuration.
        
        Checks that tables referenced in scheduling exist in include_tables and
        are not in exclude_tables.
        
        Args:
            scheduling_schemas: Schemas from scheduling configuration
            filtering: Filtering configuration with include/exclude tables
            db_schemas: Set of valid schemas from database.schema
            is_nested: Whether this is nested format validation (True) or flat format (False)
        
        Raises:
            ValueError: If table-level validation fails
        """
        undefined_schemas = []
        orphaned_tables = []
        excluded_tables = []
        unlisted_schemas = []
        normalize_case = filtering.get("classification", {}).get("normalize_case", True) if not isinstance(filtering, dict) else True
        
        # Try to get normalize_case from config if passed separately
        for schema_cfg in filtering.values():
            if isinstance(schema_cfg, dict) and "classification" in schema_cfg:
                normalize_case = schema_cfg.get("classification", {}).get("normalize_case", True)
                break
        
        # Get all schemas that have filtering configured
        filtering_schemas = set(filtering.keys()) if filtering else set()
        
        for schema_name, schema_schedule in scheduling_schemas.items():
            if not isinstance(schema_schedule, dict):
                continue
            
            # Get tables from scheduling
            scheduled_tables = schema_schedule.get("tables", {})
            if not scheduled_tables:
                # Schema-level scheduling is OK, no tables configured
                continue
            
            # CHECK 1: Schema must be listed in database.schema
            if schema_name not in db_schemas:
                unlisted_schemas.append(schema_name)
                continue
            
            # CHECK 2: Schema must exist in filtering
            if schema_name not in filtering_schemas:
                undefined_schemas.append(schema_name)
                continue
            
            # Get include_tables and exclude_tables for this schema
            schema_filtering = filtering.get(schema_name, {})
            include_tables = schema_filtering.get("include_tables", []) if isinstance(schema_filtering, dict) else []
            exclude_tables_list = schema_filtering.get("exclude_tables", []) if isinstance(schema_filtering, dict) else []
            
            # If include_tables is empty, NO tables are included
            if not include_tables:
                for table_name in scheduled_tables.keys():
                    orphaned_tables.append(f"{schema_name}.{table_name}")
                continue
            
            # When include_tables is ["*"], we can't validate which tables exist
            # But we MUST still check against exclude_tables
            is_wildcard_include = include_tables == ["*"]
            
            if is_wildcard_include:
                # With wildcard, only check exclude_tables
                excluded_tables_set = set(
                    t.upper() if normalize_case else t 
                    for t in exclude_tables_list
                )
                
                for table_name in scheduled_tables.keys():
                    normalized_table = table_name.upper() if normalize_case else table_name
                    
                    if normalized_table in excluded_tables_set:
                        excluded_tables.append(f"{schema_name}.{table_name}")
                
                # Skip further validation for this schema (can't validate without database query)
                self.logger.debug(
                    "Schema '%s' has wildcard include_tables, validating scheduling only against exclude_tables",
                    schema_name
                )
                continue
            
            # For non-wildcard include_tables, validate both include and exclude
            included_tables_set = set(
                t.upper() if normalize_case else t 
                for t in include_tables
            )
            excluded_tables_set = set(
                t.upper() if normalize_case else t 
                for t in exclude_tables_list
            )
            
            # CHECK 3: Each scheduled table must be in include_tables AND not in exclude_tables
            for table_name in scheduled_tables.keys():
                normalized_table = table_name.upper() if normalize_case else table_name
                
                # Check if excluded (higher priority - report excluded first)
                if normalized_table in excluded_tables_set:
                    excluded_tables.append(f"{schema_name}.{table_name}")
                # Check if not included
                elif normalized_table not in included_tables_set:
                    orphaned_tables.append(f"{schema_name}.{table_name}")
        
        # FAIL on unlisted schemas (not in database.schema)
        if unlisted_schemas:
            raise ValueError(
                f"Scheduling references schemas not in database.schema: {', '.join(unlisted_schemas)}. "
                f"Add these schemas to database.schema list first."
            )
        
        # FAIL on undefined schemas
        if undefined_schemas:
            raise ValueError(
                f"Scheduling references undefined schemas (not in filtering): {', '.join(undefined_schemas)}. "
                f"Available schemas: {', '.join(sorted(filtering_schemas))}"
            )
        
        # FAIL on excluded tables
        if excluded_tables:
            raise ValueError(
                f"Scheduling contains tables that are explicitly excluded: {', '.join(excluded_tables)}. "
                f"Remove these from scheduling or remove them from the corresponding exclude_tables list."
            )
        
        # FAIL on orphaned tables
        if orphaned_tables:
            raise ValueError(
                f"Scheduling contains tables not in their schema's include_tables: {', '.join(orphaned_tables)}. "
                f"Remove these from scheduling or add them to the corresponding include_tables list."
            )
        
        self.logger.debug("Scheduling table-level validation passed: all tables are properly configured")
    
    def _validate_scheduling_with_databases(self, config: Dict[str, Any]) -> None:
        """Validate multi-database scheduling configuration.
        
        Checks:
        1. All database aliases in scheduling.databases exist in database.databases
        2. All schemas in scheduling.databases[DB].schemas exist in filtering
        3. Each schema belongs to only one database
        4. Schema's database in scheduling matches filtering.SCHEMA.database if both specified
        
        Only validates when in multi-database mode (database.databases is configured).
        In single-database mode, auto-migrated 'default_database' is silently ignored.
        
        Args:
            config: Configuration dictionary containing scheduling, filtering, and database sections.
        
        Raises:
            ValueError: If multi-database scheduling validation fails.
        """
        database_cfg = config.get("database", {})
        databases = database_cfg.get("databases", {})
        filtering = config.get("filtering", {})
        scheduling = config.get("scheduling", {})
        
        # Check if in multi-database mode or single-database mode
        is_multi_db_mode = bool(databases)
        
        # Multi-database scheduling is optional
        scheduled_databases = scheduling.get("databases", {})
        if not scheduled_databases:
            self.logger.debug("No multi-database scheduling found, skipping validation")
            return
        
        # In single-database mode, auto-migrated 'default_database' is OK (silently ignore)
        if not is_multi_db_mode:
            self.logger.debug("Single-database mode detected, skipping multi-database scheduling validation")
            return
        
        # Database aliases in scheduling must exist in database.databases
        invalid_db_aliases = []
        for db_alias in scheduled_databases.keys():
            if not (isinstance(databases, dict) and db_alias in databases):
                available_dbs = list(databases.keys()) if isinstance(databases, dict) else []
                invalid_db_aliases.append(
                    f"'{db_alias}' not in database.databases. Available: {', '.join(available_dbs) if available_dbs else 'None'}"
                )
        
        if invalid_db_aliases:
            raise ValueError(
                f"Scheduling references invalid database aliases:\n  - "
                + "\n  - ".join(invalid_db_aliases)
            )
        
        # Track schema-to-database mapping to prevent duplicates
        schema_to_db = {}
        filtering_schemas = set(filtering.keys()) if filtering else set()
        
        # Validate each database's schema configuration
        for db_alias, db_schedule in scheduled_databases.items():
            if not isinstance(db_schedule, dict):
                continue
            
            scheduled_schemas = db_schedule.get("schemas", {})
            if not scheduled_schemas:
                continue
            
            for schema_name in scheduled_schemas.keys():
                # Schema must exist in filtering
                if schema_name not in filtering_schemas:
                    raise ValueError(
                        f"Scheduling references undefined schema '{schema_name}' in database '{db_alias}'. "
                        f"Available in filtering: {', '.join(sorted(filtering_schemas))}"
                    )
                
                # Check for duplicate schema assignments (schema in multiple databases)
                if schema_name in schema_to_db:
                    existing_db = schema_to_db[schema_name]
                    raise ValueError(
                        f"Schema '{schema_name}' cannot belong to multiple databases. "
                        f"Already assigned to '{existing_db}', now also in '{db_alias}'. "
                        f"Each schema must belong to exactly one database."
                    )
                
                schema_to_db[schema_name] = db_alias
                
                # If schema has explicit database in filtering, verify it matches
                schema_cfg = filtering.get(schema_name, {})
                if isinstance(schema_cfg, dict):
                    filtering_db = schema_cfg.get("database")
                    if filtering_db and filtering_db != db_alias:
                        raise ValueError(
                            f"Schema '{schema_name}' database mismatch: "
                            f"filtering specifies '{filtering_db}' but scheduling assigns to '{db_alias}'. "
                            f"Database assignment must be consistent."
                        )
        
        self.logger.debug(
            "Multi-database scheduling validation passed: %d databases, %d schemas validated",
            len(scheduled_databases),
            len(schema_to_db)
        )

    def _validate_schema_database_mapping(self, config: Dict[str, Any]) -> None:
        """Validate schema-to-database mapping configuration.
        
        Validates:
        1. All schemas in filtering are listed in database.schema
        2. If filtering.SCHEMA.database is specified, that database alias must exist
        3. Schemas without .database field use the default database
        
        Args:
            config: Configuration dictionary containing 'filtering' and 'database' sections
        
        Raises:
            ValueError: If schema mapping is invalid
        """
        database_cfg = config.get("database", {})
        databases = database_cfg.get("databases", {})
        filtering = config.get("filtering", {})
        db_schemas = set(database_cfg.get("schemas", []))
        
        # Get default database alias
        default_db_alias = database_cfg.get("sid") or database_cfg.get("connection_string") or "default"
        
        if not filtering:
            self.logger.debug("No filtering configuration, skipping schema-database mapping validation")
            return
        
        unmapped_schemas = []
        invalid_db_refs = []
        
        for schema_name, schema_cfg in filtering.items():
            if not isinstance(schema_cfg, dict):
                continue
            
            # CHECK 1: Schema must be in database.schema
            if schema_name not in db_schemas:
                unmapped_schemas.append(schema_name)
                continue
            
            # CHECK 2: If database field specified, it must be valid
            db_alias = schema_cfg.get("database")
            if db_alias:
                # Multi-database mode: verify database alias exists
                if not (isinstance(databases, dict) and db_alias in databases):
                    available_dbs = list(databases.keys()) if isinstance(databases, dict) else []
                    invalid_db_refs.append(
                        f"{schema_name}: references database '{db_alias}' which is not configured. "
                        f"Available: {', '.join(available_dbs) if available_dbs else 'None (legacy single-db mode)'}"
                    )
        
        # FAIL on unmapped schemas
        if unmapped_schemas:
            raise ValueError(
                f"Filtering references schemas not in database.schema: {', '.join(unmapped_schemas)}. "
                f"Add these to database.schema list. Schemas in database.schema: {', '.join(sorted(db_schemas))}"
            )
        
        # FAIL on invalid database references
        if invalid_db_refs:
            raise ValueError(
                f"Invalid database references:\n  - "
                + "\n  - ".join(invalid_db_refs)
            )
        
        self.logger.debug(
            "Schema-database mapping validation passed: %d schemas validated, default database=%s",
            len(filtering),
            default_db_alias
        )

    def load(self) -> Dict[str, Any]:
        """Load and validate configuration with graceful error handling.
        
        Handles configuration errors gracefully:
        - File not found: Provides helpful message to user
        - YAML parse errors: Reports line numbers
        - Validation errors: Shows specific field errors with user-friendly messages
        - Environment variable expansion: Checks for missing variables
        
        Returns:
            Validated configuration dictionary
        
        Raises:
            ValueError: If configuration is invalid (after showing user message)
            FileNotFoundError: If config file not found (after showing user message)
        """
        try:
            config_path = self._resolve_config_path()
        except FileNotFoundError as e:
            ErrorHandler.handle_configuration_error(
                e, "configuration file", show_user_message=True
            )
            raise
        
        self.logger.debug("Loading YAML configuration from: %s", config_path)
        
        try:
            with config_path.open("r", encoding="utf-8") as fh:
                try:
                    raw_config = yaml.load(fh, Loader=SafeYAMLLoader) or {}
                except DuplicateKeyError as e:
                    msg = f"Configuration file contains duplicate keys at {e}"
                    ErrorHandler.handle_configuration_error(
                        ValueError(msg), "YAML parsing", show_user_message=True
                    )
                    raise
        except IOError as e:
            msg = f"Cannot read configuration file: {e}"
            ErrorHandler.handle_configuration_error(
                IOError(msg), "file I/O", show_user_message=True
            )
            raise
        
        self.logger.debug("YAML parsed, applying env overrides")
        raw_config = self._apply_env_overrides(raw_config)
        
        self.logger.debug("Expanding environment variables (${env:VAR_NAME} syntax)")
        try:
            raw_config = self._expand_env_variables(raw_config)
        except ValueError as e:
            ErrorHandler.handle_configuration_error(
                e, "environment variables", show_user_message=True
            )
            raise
        
        # VALIDATE PATTERNS AND BOUNDS (NEW)
        self.logger.debug("Validating configuration patterns and bounds")
        try:
            is_valid, errors = ConfigValidator.validate_full_config(raw_config)
            if not errors and  not is_valid:
                errors = ["Configuration validation failed"]
            if errors:
                error_summary = "\n".join(f"  - {err}" for err in errors[:5])
                msg = f"Configuration validation failed:\n{error_summary}"
                ErrorHandler.handle_configuration_error(
                    ValueError(msg), "configuration validation", show_user_message=True
                )
                raise ValueError(msg)
        except ValueError as e:
            if "Configuration validation failed" not in str(e):
                ErrorHandler.handle_configuration_error(
                    e, "configuration validation", show_user_message=True
                )
            raise
        
        # APPLY MIGRATIONS (NEW)
        current_version = raw_config.get('metadata', {}).get('version', '1.0')
        target_version = '2.0'  # Target version for current code
        if current_version != target_version:
            self.logger.info(
                "Migrating configuration from version %s to %s",
                current_version, target_version
            )
            try:
                migration_mgr = get_global_migration_manager()
                raw_config, migrations_applied = migration_mgr.migrate(
                    raw_config, current_version, target_version
                )
                for migration in migrations_applied:
                    self.logger.info("Applied migration: %s", migration)
            except Exception as e:
                self.logger.error("Configuration migration failed: %s", e)
                ErrorHandler.handle_configuration_error(
                    e, "configuration migration", show_user_message=True
                )
                raise
        
        try:
            self.logger.debug("Validating configuration against pydantic models")
            validated = AppConfig.model_validate(raw_config)
        except ValidationError as exc:
            error_summary = "\n".join([
                f"  - {error['loc'][0]}: {error['msg']}" 
                for error in exc.errors()[:5]  # Show first 5 errors
            ])
            msg = f"Configuration validation failed:\n{error_summary}"
            ErrorHandler.handle_configuration_error(
                ValueError(msg), "schema validation", show_user_message=True
            )
            raise
        
        # Validate column classifications reference valid tables
        self.logger.debug("Validating column classifications against include_tables")
        try:
            validated_dict = validated.model_dump()
            self._validate_column_classifications(validated_dict)
        except ValueError as e:
            ErrorHandler.handle_configuration_error(
                e, "column_classifications", show_user_message=True
            )
            raise
        
        # Validate exclude_columns reference valid tables
        self.logger.debug("Validating exclude_columns against include_tables and exclude_tables")
        try:
            self._validate_exclude_columns(validated_dict)
        except ValueError as e:
            ErrorHandler.handle_configuration_error(
                e, "exclude_columns", show_user_message=True
            )
            raise
        
        # Validate growth_detection and scheduling consistency
        self.logger.debug("Validating growth_detection and scheduling consistency")
        try:
            self._validate_growth_detection_and_scheduling(validated_dict)
        except ValueError as e:
            ErrorHandler.handle_configuration_error(
                e, "scheduling and growth_detection", show_user_message=True
            )
            raise
        
        # Validate primary key columns reference valid tables
        self.logger.debug("Validating primary_key_columns against include_tables")
        try:
            self._validate_primary_key_columns(validated_dict)
        except ValueError as e:
            ErrorHandler.handle_configuration_error(
                e, "primary_key_columns", show_user_message=True
            )
            raise
        
        # Validate scheduling references valid tables
        self.logger.debug("Validating scheduling against include_tables")
        try:
            self._validate_scheduling(validated_dict)
        except ValueError as e:
            ErrorHandler.handle_configuration_error(
                e, "scheduling", show_user_message=True
            )
            raise
        
        # Validate multi-database scheduling configuration
        self.logger.debug("Validating multi-database scheduling configuration")
        try:
            self._validate_scheduling_with_databases(validated_dict)
        except ValueError as e:
            ErrorHandler.handle_configuration_error(
                e, "multi-database scheduling", show_user_message=True
            )
            raise
        
        # Validate schema-to-database mapping
        self.logger.debug("Validating schema-database mapping configuration")
        try:
            self._validate_schema_database_mapping(validated_dict)
        except ValueError as e:
            ErrorHandler.handle_configuration_error(
                e, "schema-database mapping", show_user_message=True
            )
            raise
        
        self.logger.debug("Configuration loaded and validated successfully")
        print("[OK] Configuration loaded and validated successfully")
        return validated_dict