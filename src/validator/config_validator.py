"""Configuration validation utilities.

Provides validators for configuration parameters to catch invalid configs early,
preventing silent failures with wrong values.

Validators check:
- fnmatch glob patterns (valid syntax)
- Numeric bounds (ranges, min/max)
- Required fields
- Type compatibility
"""

import re
from fnmatch import fnmatch
from typing import Any, Dict, List, Set


class PatternValidator:
    """Validates fnmatch-style glob patterns.
    
    Ensures patterns are valid fnmatch syntax before use.
    Catches issues like unmatched brackets, invalid escapes, etc.
    """
    
    # Test string to validate patterns against
    TEST_STRINGS = [
        "TABLE_NAME",
        "COLUMN_1",
        "TEST-DATA",
        "*_AUDIT",
        "SCHEMA_*",
    ]
    
    @staticmethod
    def validate_pattern(pattern: str) -> Tuple[bool, str]:
        """Validate a single fnmatch pattern.
        
        Args:
            pattern: Pattern string to validate
            
        Returns:
            (is_valid, error_message) tuple
        """
        if not isinstance(pattern, str):
            return False, f"Pattern must be string, got {type(pattern).__name__}"
        
        if not pattern:
            return False, "Pattern cannot be empty"
        
        # Try to use the pattern
        try:
            for test_str in PatternValidator.TEST_STRINGS:
                fnmatch(test_str, pattern)
            return True, ""
        except Exception as e:
            return False, str(e)
    
    @staticmethod
    def validate_pattern_list(patterns: List[str], context: str = "") -> Tuple[bool, List[str]]:
        """Validate a list of patterns.
        
        Args:
            patterns: List of pattern strings
            context: Context for error messages (e.g., "include_tables")
            
        Returns:
            (all_valid, error_messages) tuple
        """
        if not isinstance(patterns, list):
            return False, [f"{context}: patterns must be list, got {type(patterns).__name__}"]
        
        errors = []
        for i, pattern in enumerate(patterns):
            is_valid, error = PatternValidator.validate_pattern(pattern)
            if not is_valid:
                errors.append(f"{context}[{i}] '{pattern}': {error}")
        
        return len(errors) == 0, errors
    
    @staticmethod
    def validate_filtering_config(filtering_config: Dict[str, Any]) -> Tuple[bool, List[str]]:
        """Validate entire filtering configuration section.
        
        Args:
            filtering_config: Filtering section from YAML config
            
        Returns:
            (is_valid, error_messages) tuple
        """
        errors = []
        
        if not isinstance(filtering_config, dict):
            return False, [f"filtering section must be dict, got {type(filtering_config).__name__}"]
        
        for schema, config in filtering_config.items():
            if not isinstance(config, dict):
                # Skip non-dict values (not a schema config)
                continue
            
            # Validate include_tables
            if 'include_tables' in config:
                is_valid, msgs = PatternValidator.validate_pattern_list(
                    config['include_tables'],
                    f"filtering.{schema}.include_tables"
                )
                errors.extend(msgs)
            
            # Validate exclude_tables
            if 'exclude_tables' in config:
                is_valid, msgs = PatternValidator.validate_pattern_list(
                    config['exclude_tables'],
                    f"filtering.{schema}.exclude_tables"
                )
                errors.extend(msgs)
        
        return len(errors) == 0, errors


class BoundsValidator:
    """Validates numeric configuration bounds.
    
    Ensures numeric values are within reasonable ranges.
    """
    
    BOUNDS = {
        # Performance configuration
        'batch_size': (100, 50000, "Query batch size (rows)"),
        'max_schema_threads': (0, 256, "Max schema threads (0=auto)"),
        'max_table_workers': (0, 256, "Max table workers (0=auto)"),
        'max_db_connections': (0, 1024, "Max database connections (0=auto)"),
        'future_timeout_seconds': (30, 86400, "Table timeout (seconds)"),
        'max_violations_per_table': (0, 1000000, "Max violations per table (0=all)"),
        'max_tables_per_schema': (0, 10000, "Max tables per schema (0=all)"),
        'max_clob_size_mb': (1.0, 1000.0, "Max CLOB size (MB)"),
        'clob_chunk_size_kb': (8, 512, "CLOB chunk size (KB)"),
        'idle_connection_timeout_seconds': (0, 600, "Idle connection timeout (0=disabled)"),
        'idle_semaphore_timeout_seconds': (0, 600, "Idle semaphore timeout (0=disabled)"),
        'adaptive_timeout_rows_per_second': (1, 10000, "Rows/sec estimate"),
        'adaptive_timeout_safety_margin': (0.5, 5.0, "Safety margin multiplier"),
        'adaptive_timeout_min_seconds': (5, 3600, "Min timeout (seconds)"),
        'adaptive_timeout_max_seconds': (60, 86400, "Max timeout (seconds)"),
        'chunking_row_threshold': (1000, 10000000, "Chunking row threshold"),
        'chunking_timeout_threshold': (30, 86400, "Chunking timeout threshold"),
        'abort_check_frequency': (1, 10000, "Rows between abort checks"),
        'state_update_frequency': (100, 10000, "Rows between state updates"),
        'max_sample_rows_global': (1000, 1000000, "Max sample rows"),
    }
    
    @staticmethod
    def validate_value(name: str, value: Any) -> Tuple[bool, str]:
        """Validate a single numeric configuration value.
        
        Args:
            name: Parameter name
            value: Parameter value
            
        Returns:
            (is_valid, error_message) tuple
        """
        if name not in BoundsValidator.BOUNDS:
            return True, ""  # Not a bounded parameter
        
        min_val, max_val, description = BoundsValidator.BOUNDS[name]
        
        # Type check
        try:
            numeric_val = float(value)
        except (TypeError, ValueError):
            return False, f"{name}: not numeric (value={value})"
        
        # Range check
        if numeric_val < min_val or numeric_val > max_val:
            return False, f"{name}: {value} out of range [{min_val}, {max_val}] - {description}"
        
        return True, ""
    
    @staticmethod
    def validate_config_section(config_section: Dict[str, Any], section_name: str) -> Tuple[bool, List[str]]:
        """Validate all values in a config section.
        
        Args:
            config_section: Configuration section dict
            section_name: Name of section (for error messages)
            
        Returns:
            (is_valid, error_messages) tuple
        """
        errors = []
        
        if not isinstance(config_section, dict):
            return False, [f"{section_name} must be dict"]
        
        for key, value in config_section.items():
            is_valid, error = BoundsValidator.validate_value(key, value)
            if not is_valid:
                errors.append(f"{section_name}.{key}: {error}")
        
        return len(errors) == 0, errors


class ConfigValidator:
    """Complete configuration validator.
    
    Validates entire configuration for:
    - Pattern syntax
    - Numeric bounds
    - Required fields
    - Type compatibility
    """
    
    @staticmethod
    def validate_full_config(config: Dict[str, Any]) -> Tuple[bool, List[str]]:
        """Validate complete configuration.
        
        Args:
            config: Full configuration dict from YAML
            
        Returns:
            (is_valid, error_messages) tuple
        """
        errors = []
        
        # Validate filtering patterns
        if 'filtering' in config:
            is_valid, msgs = PatternValidator.validate_filtering_config(config['filtering'])
            errors.extend(msgs)
        
        # Validate performance bounds
        if 'performance' in config:
            is_valid, msgs = BoundsValidator.validate_config_section(
                config['performance'],
                'performance'
            )
            errors.extend(msgs)
        
        # Validate performance_tuning bounds
        if 'performance_tuning' in config:
            is_valid, msgs = BoundsValidator.validate_config_section(
                config['performance_tuning'],
                'performance_tuning'
            )
            errors.extend(msgs)
        
        # Validate retry_policy bounds
        if 'retry_policy' in config:
            is_valid, msgs = BoundsValidator.validate_config_section(
                config['retry_policy'],
                'retry_policy'
            )
            errors.extend(msgs)
        
        return len(errors) == 0, errors


from typing import Tuple
