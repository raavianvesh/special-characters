"""
Column Classification Module.

Provides classification of database columns into predefined types.
Classification determines which character set is used for validation.

Classification Sources (in priority order):
    1. User Corrections (classification_corrections.yaml) - highest priority
    2. Explicit mapping in db_config.yaml (column_classifications section) - PERMANENT
    3. Per-table YAML files (validation_results/SCHEMA/TABLE.yaml)
       ↳ Contains AI classifications from previous runs (AI learns/caches)
       ↳ Reused if available; fresh AI classification if not
    4. AI-based classification using GitHub Copilot SDK (if enabled)
       ↳ AI ONLY classifies columns WITHOUT explicit config mappings
       ↳ Config takes precedence - AI respects dry_config.yaml
    5. Pattern-based matching from classification_patterns
    6. Default type from configuration (typically 'superset')

AI Respects Configuration:
    - Explicit mappings in column_classifications are NEVER passed to AI
    - AI only processes columns without explicit config classification
    - This ensures AI cannot override or interfere with your config
    - Config mappings survive cleanup; AI caches do not

AI Learning Mechanism:
    Run 1: AI classifies column X as "person_name"
           → Stored in validation_results/SCHEMA/TABLE.yaml
    Run 2: Check TABLE.yaml, find previous classification for X
           → Load and reuse "person_name" (avoid re-running AI)
    After cleanup: clean-all.sh deletes TABLE.yaml
    Run 3: No previous classification, AI runs fresh
"""

import fnmatch
import logging
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Set, Tuple

from .utils.sanitization import sanitize_for_log

if TYPE_CHECKING:
    from .metadata_manager import MetadataManager


class ColumnClassifier:
    """Classifies database columns into predefined types for validation.
    
    This class handles column classification from multiple sources with explicit
    awareness of configuration. AI-based classification respects explicit config:
    
    1. Explicit mappings in configuration (highest priority) - PERMANENT
       ↳ From column_classifications in db_config.yaml
       ↳ AI will NOT process columns with explicit config mappings
    
    2. AI-based classification via GitHub Copilot SDK (if enabled)
       ↳ Only applied to columns WITHOUT explicit config mappings
       ↳ Ensures AI respects your configuration
    
    3. Pattern-based suggestions (during dry-run or fallback)
    
    4. Default fallback type (lowest priority)
    
    Configuration Awareness:
        The classifier is fully aware of explicit configuration mappings.
        When enabled=True and columns are provided for AI classification:
        - First checks column_classifications in db_config.yaml
        - Filters out any columns with explicit config mappings
        - Only passes unclassified columns to AI
        - This prevents AI from overriding or duplicating config mappings
    
    Thread Safety:
        This class is thread-safe for read operations (get_type, suggest_type).
        Classification data is read-only after initialization.
    
    Attributes:
        config: Configuration dictionary containing classification settings.
        logger: Logger instance for this class.
    
    Example:
        >>> classifier = ColumnClassifier(config)
        >>> 
        >>> # Get explicit classification (validation mode)
        >>> col_type = classifier.get_type("HR", "EMPLOYEES", "FIRST_NAME")
        >>> print(col_type)  # "person_name" or "superset"
        >>> 
        >>> # Suggest classification based on AI + patterns (dry-run mode)
        >>> suggested = classifier.suggest_type("EMAIL_ADDRESS")
        >>> print(suggested)  # ("email", "ai" or "*EMAIL*")
    """
    
    def __init__(
        self,
        config: Dict[str, Any],
        metadata_manager: Optional["MetadataManager"] = None,
        output_dir: Optional[Path] = None,
    ) -> None:
        """Initialize classifier with configuration.
        
        Args:
            config: Configuration dictionary containing:
                - column_classifications: Explicit SCHEMA.TABLE.COLUMN mappings
                - classification_patterns: Patterns for auto-classification
                - classification_exclude_patterns: Patterns to exclude
                - classification.default_type: Fallback type
                - classification.normalize_case: Whether to uppercase keys
                - classification.warn_on_unclassified: Log warning on default
                - classification.use_ai: Enable AI-based classification
                - column_types: Valid type definitions
            metadata_manager: Optional MetadataManager for loading per-table
                             classifications from YAML files. If provided,
                             enables lazy-loading of classifications per-schema.
            output_dir: Optional output directory for storing user corrections.
                       Used by ClassificationFeedbackManager. If None, defaults to
                       validation_results/.
        """
        self.config = config
        self.logger = logging.getLogger(__name__)
        
        # Initialize feedback manager for user corrections
        # Corrections have HIGHEST priority in get_type() classification
        from pathlib import Path
        from .classification_feedback import ClassificationFeedbackManager
        
        self._feedback_manager = ClassificationFeedbackManager(output_dir=output_dir)
        
        # Metadata manager for lazy-loading per-table classifications
        self._metadata_manager = metadata_manager
        # Cache for lazy-loaded schema classifications: {SCHEMA: {TABLE: {COLUMN: type}}}
        self._schema_classifications_cache: Dict[str, Dict[str, Dict[str, str]]] = {}
        
        # Extract classification settings
        classification_config = config.get("classification", {})
        self._default_type = classification_config.get("default_type", "superset")
        self._normalize_case = classification_config.get("normalize_case", True)
        self._warn_on_unclassified = classification_config.get("warn_on_unclassified", True)
        self._use_ai = classification_config.get("use_ai", False)
        self._ai_validation_sample_rows = classification_config.get("ai_validation_sample_rows", 10)
        # AI validation threshold (default 10%) - reject if more than this % of samples fail
        self._ai_validation_threshold = classification_config.get(
            "ai_classification_validation_threshold", 0.10
        )
        
        # Pattern builder for AI validation (set via set_pattern_builder)
        self._pattern_builder = None
        
        # Load explicit classifications (supports both nested and flat formats)
        raw_classifications = config.get("column_classifications") or {}
        self._classifications = self._parse_column_classifications(raw_classifications)
        
        # Load pattern definitions
        self._patterns = config.get("classification_patterns") or {}
        self._exclude_patterns = config.get("classification_exclude_patterns") or {}
        
        # Load valid type names and their descriptions
        column_types_config = config.get("column_types", {})
        self._valid_types = set(column_types_config.keys())
        if not self._valid_types:
            # Default types if none configured
            self._valid_types = {
                "person_name", "address", "email", 
                "file_name", "general", "superset"
            }
        
        # Extract type descriptions for AI classifier
        self._type_descriptions = {}
        for type_name, type_config in column_types_config.items():
            if isinstance(type_config, dict) and "description" in type_config:
                self._type_descriptions[type_name] = type_config["description"]
        
        # Initialize AI classifier if enabled
        self._ai_classifier = None
        if self._use_ai:
            try:
                from .ai_classifier import AIColumnClassifier
                self._ai_classifier = AIColumnClassifier(
                    valid_types=self._valid_types,
                    default_type=self._default_type,
                    enabled=True,
                    type_descriptions=self._type_descriptions,
                )
                self.logger.info("AI-based column classification enabled with %d type descriptions", 
                                 len(self._type_descriptions))
            except ImportError as e:
                self.logger.warning(
                    "Failed to initialize AI classifier: %s. Falling back to pattern matching.",
                    str(e),
                )
        
        self.logger.debug(
            "ColumnClassifier initialized: %d explicit mappings, %d pattern types, AI=%s, ai_validation_rows=%d",
            len(self._classifications),
            len(self._patterns),
            "enabled" if self._ai_classifier else "disabled",
            self._ai_validation_sample_rows,
        )
    
    def _parse_column_classifications(
        self, raw_classifications: Dict
    ) -> Dict[str, str]:
        """Parse column classifications from config, supporting both formats.
        
        Supports two formats:
        
        1. Nested hierarchical format (preferred):
           column_classifications:
             SCHEMA:
               TABLE:
                 COLUMN: type
        
        2. Flat dotted format (legacy):
           column_classifications:
             SCHEMA.TABLE.COLUMN: type
        
        Args:
            raw_classifications: Raw classifications dict from config.
        
        Returns:
            Flattened dict with keys as "SCHEMA.TABLE.COLUMN" format.
        """
        result: Dict[str, str] = {}
        
        for key, value in raw_classifications.items():
            if isinstance(value, dict):
                # Nested format: key is schema name, value is {table: {column: type}}
                schema = key.upper() if self._normalize_case else key
                for table_name, columns in value.items():
                    if isinstance(columns, dict):
                        table = table_name.upper() if self._normalize_case else table_name
                        for col_name, col_type in columns.items():
                            column = col_name.upper() if self._normalize_case else col_name
                            full_key = f"{schema}.{table}.{column}"
                            result[full_key] = col_type
                            self.logger.debug(
                                "Loaded explicit classification: %s -> %s",
                                full_key, col_type
                            )
                    else:
                        self.logger.warning(
                            "Invalid column_classifications format for table '%s.%s': expected dict",
                            key, table_name
                        )
            elif isinstance(value, str):
                # Flat format: key is "SCHEMA.TABLE.COLUMN", value is type
                full_key = key.upper() if self._normalize_case else key
                result[full_key] = value
                self.logger.debug(
                    "Loaded explicit classification: %s -> %s",
                    full_key, value
                )
            else:
                self.logger.warning(
                    "Invalid column_classifications value for key '%s': expected str or dict",
                    key
                )
        
        return result
    
    def _load_schema_classifications(self, schema: str) -> None:
        """Lazy-load classifications from per-table YAML files for a schema.
        
        Reads all <table>.yaml files in validation_results/<schema>/ and extracts
        classification_type for each column. Results are cached in
        _schema_classifications_cache.
        
        Args:
            schema: Database schema name to load classifications for.
        """
        schema_key = schema.upper() if self._normalize_case else schema
        
        # Already loaded
        if schema_key in self._schema_classifications_cache:
            return
        
        # No metadata manager available
        if self._metadata_manager is None:
            self._schema_classifications_cache[schema_key] = {}
            return
        
        schema_classifications: Dict[str, Dict[str, str]] = {}
        schema_dir = self._metadata_manager.output_dir / schema
        
        if not schema_dir.exists():
            self.logger.debug(
                "No per-table YAML files found for schema '%s' (directory does not exist)",
                schema,
            )
            self._schema_classifications_cache[schema_key] = {}
            return
        
        # Read all table YAML files in the schema directory
        for yaml_file in schema_dir.glob("*.yaml"):
            # Skip rollup.yaml and other non-table files
            if yaml_file.stem in ("rollup",):
                continue
            
            table_name = yaml_file.stem
            table_key = table_name.upper() if self._normalize_case else table_name
            
            try:
                metadata = self._metadata_manager.read_metadata(schema, table_name)
                if metadata and "columns" in metadata:
                    table_classifications: Dict[str, str] = {}
                    for col_name, col_data in metadata["columns"].items():
                        if isinstance(col_data, dict):
                            col_type = col_data.get("classification_type")
                            if col_type:
                                col_key = col_name.upper() if self._normalize_case else col_name
                                table_classifications[col_key] = col_type
                    
                    if table_classifications:
                        schema_classifications[table_key] = table_classifications
            except Exception as e:
                self.logger.warning(
                    "Failed to load classifications from %s: %s",
                    sanitize_for_log(str(yaml_file)),
                    str(e),
                )
        
        self._schema_classifications_cache[schema_key] = schema_classifications
        self.logger.info(
            "Loaded %d table classifications from per-table YAML files for schema '%s'",
            len(schema_classifications),
            schema,
        )
    
    def _get_per_table_type(
        self,
        schema: str,
        table: str,
        column: str,
    ) -> Optional[str]:
        """Get classification type from per-table YAML files (lazy-loaded).
        
        Triggers lazy-load of schema classifications if not already cached.
        
        Args:
            schema: Database schema name.
            table: Table name.
            column: Column name.
        
        Returns:
            Classification type if found in per-table YAML, None otherwise.
        """
        # Trigger lazy load for this schema
        self._load_schema_classifications(schema)
        
        schema_key = schema.upper() if self._normalize_case else schema
        table_key = table.upper() if self._normalize_case else table
        column_key = column.upper() if self._normalize_case else column
        
        schema_data = self._schema_classifications_cache.get(schema_key, {})
        table_data = schema_data.get(table_key, {})
        
        return table_data.get(column_key)
    
    def set_pattern_builder(self, pattern_builder: Any) -> None:
        """Set the pattern builder for AI classification validation.
        
        The pattern builder is used to validate AI classifications against
        sample data before accepting them.
        
        Args:
            pattern_builder: PatternBuilder instance for character validation.
        """
        self._pattern_builder = pattern_builder
    
    def suggest_type(self, column: str) -> Tuple[str, Optional[str]]:
        """Suggest classification type for a column based on name patterns.
        
        Uses classification_patterns from config to match against column name.
        Returns the first matching type and the pattern that matched.
        
        Args:
            column: Column name to classify.
        
        Returns:
            Tuple of (classification_type, pattern_matched) or (default_type, None) if no match.
        """
        column_upper = column.upper() if self._normalize_case else column
        
        # Try to match against classification patterns
        for col_type, patterns in self._patterns.items():
            if patterns:
                for pattern in patterns:
                    # Use fnmatch for pattern matching (* and ? wildcards)
                    if fnmatch.fnmatch(column_upper, pattern.upper()):
                        # Check if column should be excluded
                        exclude_patterns = self._exclude_patterns.get(col_type, [])
                        excluded = False
                        for exclude_pattern in exclude_patterns:
                            if fnmatch.fnmatch(column_upper, exclude_pattern.upper()):
                                excluded = True
                                break
                        
                        if not excluded:
                            return (col_type, pattern)
        
        # No pattern matched, return default
        return (self._default_type, None)

    
    def get_type(
        self,
        schema: str,
        table: str,
        column: str,
    ) -> str:
        """Get the classification type for a specific column.
        
        Classification priority (highest to lowest):
        1. USER CORRECTIONS (persisted in classification_corrections.yaml)
           Prevents AI from repeating same mistakes across runs
        2. Explicit mappings in config (column_classifications in db_config.yaml)
        3. Per-table YAML files (validation_results/<schema>/<table>.yaml)
        4. Default type (superset)
        
        Args:
            schema: Database schema name.
            table: Table name.
            column: Column name.
        
        Returns:
            Classification type (e.g., "person_name", "email", "superset").
        
        Example:
            >>> classifier.get_type("HR", "EMPLOYEES", "FIRST_NAME")
            'person_name'
        """
        # PRIORITY 0: User Corrections (HIGHEST - prevents AI re-learning mistakes)
        if self._normalize_case:
            correction = self._feedback_manager.get_correction(
                schema, table, column, normalize_case=True
            )
        else:
            correction = self._feedback_manager.get_correction(
                schema, table, column, normalize_case=False
            )
        
        if correction:
            corrected_type = correction.get("corrected_type")
            self.logger.debug(
                "Column %s.%s.%s has user correction: '%s' (previously: '%s')",
                sanitize_for_log(schema),
                sanitize_for_log(table),
                sanitize_for_log(column),
                corrected_type,
                correction.get("from_type"),
            )
            return corrected_type
        
        # Build classification key
        key = f"{schema}.{table}.{column}"
        if self._normalize_case:
            key = key.upper()
        
        # Priority 1: Look up in explicit classifications (db_config.yaml)
        if key in self._classifications:
            classified_type = self._classifications[key]
            self.logger.debug(
                "Column %s explicitly classified as '%s' (from config)",
                sanitize_for_log(key),
                classified_type,
            )
            return classified_type
        
        # Priority 2: Look up in per-table YAML files (lazy-loaded)
        per_table_type = self._get_per_table_type(schema, table, column)
        if per_table_type is not None:
            self.logger.debug(
                "Column %s classified as '%s' (from per-table YAML)",
                sanitize_for_log(key),
                per_table_type,
            )
            return per_table_type
        
        # Priority 3: Use default type
        if self._warn_on_unclassified:
            self.logger.warning(
                "Column '%s' not classified, using default type '%s'",
                sanitize_for_log(key),
                self._default_type,
            )
        
        return self._default_type
    
    def record_classification_correction(
        self,
        schema: str,
        table: str,
        column: str,
        corrected_type: str,
        from_type: str,
        note: str = ""
    ) -> None:
        """Record a user correction to correct AI classification in current session.
        
        IMPORTANT: Corrections are TEMPORARY
            - Stored in: validation_results/classification_corrections.yaml
            - Deleted by: clean-all.sh (via rm -rf validation_results/)
            - Scope: Single validation run or until manual cleanup
            - For permanent corrections: add to column_classifications in db_config.yaml
        
        When the AI or pattern-based classification is wrong during validation,
        use this to correct it. The correction applies to remaining validation
        in this session and is checked before AI/patterns on next run (within
        the same session). When you run clean-all.sh, all corrections are deleted.
        
        Args:
            schema: Database schema name.
            table: Table name.
            column: Column name.
            corrected_type: Correct classification type (what you want it to be).
            from_type: Previous (wrong) classification (what AI/patterns predicted).
            note: Optional explanation of why this correction was needed.
        
        Example (temporary correction for this session):
            >>> classifier.record_classification_correction(
            ...     "HR", "EMPLOYEES", "EMAIL_ADDRESS",
            ...     corrected_type="person_name",
            ...     from_type="email",
            ...     note="Email field used in name lookups, not mail validation"
            ... )
            # EMAIL_ADDRESS now uses "person_name" for rest of this run
            # Deleted by clean-all.sh
            
        For permanent corrections, use db_config.yaml instead:
            column_classifications:
              HR:
                EMPLOYEES:
                  EMAIL_ADDRESS: "person_name"  # Survives clean-all.sh
        """
        self._feedback_manager.record_correction(
            schema,
            table,
            column,
            corrected_type=corrected_type,
            from_type=from_type,
            note=note,
            normalize_case=self._normalize_case
        )
    
    def get_classification_correction(
        self,
        schema: str,
        table: str,
        column: str
    ) -> Optional[Dict[str, Any]]:
        """Get the user correction for a column if one exists.
        
        Args:
            schema: Database schema name.
            table: Table name.
            column: Column name.
        
        Returns:
            Dict with {corrected_type, from_type, timestamp, note} if correction
            exists, None otherwise.
        """
        return self._feedback_manager.get_correction(
            schema, table, column, normalize_case=self._normalize_case
        )
    
    def clear_classification_correction(
        self,
        schema: str,
        table: str,
        column: str
    ) -> bool:
        """Remove a correction (revert to auto-classification).
        
        Args:
            schema: Database schema name.
            table: Table name.
            column: Column name.
        
        Returns:
            True if correction was removed, False if didn't exist.
        """
        return self._feedback_manager.clear_correction(
            schema, table, column, normalize_case=self._normalize_case
        )
    
    def list_classification_corrections(
        self, schema: Optional[str] = None
    ) -> Dict[str, Dict[str, Any]]:
        """List all recorded corrections, optionally filtered by schema.
        
        Args:
            schema: Optional schema to filter by. If None, returns all.
        
        Returns:
            Dict mapping SCHEMA.TABLE.COLUMN -> {corrected_type, from_type, ...}
        """
        return self._feedback_manager.list_corrections(schema)
    
    def get_correction_stats(self) -> Dict[str, Any]:
        """Get statistics about classification corrections.
        
        Returns:
            Dict with total corrections, corrections per schema, file path, etc.
        """
        return self._feedback_manager.get_stats()
    
    def get_pattern_ids(self, column_type: str) -> Optional[List[str]]:
        """Get list of pattern IDs for a column type (if using multi-pattern mode).
        
        Returns the pattern IDs (in order) if the column type has multiple
        patterns defined. Used by validation logic to apply OR-logic validation
        where patterns are checked sequentially.
        
        Args:
            column_type: Classification type (e.g., "person_name", "address").
        
        Returns:
            List of pattern_id strings in order, or None if type has no patterns
            or uses legacy allowed_chars format.
        
        Example:
            >>> pattern_ids = classifier.get_pattern_ids("person_name")
            >>> if pattern_ids:
            ...     # Type uses multi-pattern mode
            ...     for pid in pattern_ids:
            ...         print(f"Will check pattern: {pid}")
        """
        column_types_config = self.config.get("column_types", {})
        type_config = column_types_config.get(column_type)
        
        if not type_config or not isinstance(type_config, dict):
            return None
        
        # Check for patterns list (new multi-pattern format)
        patterns_list = type_config.get("patterns", [])
        if not patterns_list:
            return None
        
        # Extract pattern_ids from pattern definitions
        pattern_ids = []
        for pattern_def in patterns_list:
            if isinstance(pattern_def, dict) and "pattern_id" in pattern_def:
                pattern_ids.append(pattern_def["pattern_id"])
        
        return pattern_ids if pattern_ids else None
    
    def get_column_metadata(
        self,
        schema: str,
        table: str,
        column: str,
    ) -> Dict[str, Any]:
        """Get comprehensive metadata for a column including type and pattern IDs.
        
        Returns a dict with classification type and associated pattern IDs
        (if using multi-pattern mode) for convenient use in validation logic.
        
        Args:
            schema: Database schema name.
            table: Table name.
            column: Column name.
        
        Returns:
            Dictionary with keys:
            - 'type': Classification type (str)
            - 'patterns': List of pattern_ids (or None if not using multi-pattern)
            - 'source': Source of classification ('config', 'yaml', or 'default')
        
        Example:
            >>> metadata = classifier.get_column_metadata("HR", "EMPLOYEES", "FIRST_NAME")
            >>> print(metadata)
            {
                'type': 'person_name',
                'patterns': ['strict', 'lenient'],
                'source': 'config'
            }
        """
        column_type = self.get_type(schema, table, column)
        pattern_ids = self.get_pattern_ids(column_type)
        
        # Determine source (for logging/debugging)
        key = f"{schema}.{table}.{column}"
        if self._normalize_case:
            key = key.upper()
        
        if key in self._classifications:
            source = "config"
        elif self._metadata_manager:
            # Check if it's in a per-table YAML
            per_table_type = self._get_per_table_type(schema, table, column)
            source = "yaml" if per_table_type else "default"
        else:
            source = "default"
        
        return {
            "type": column_type,
            "patterns": pattern_ids,
            "source": source,
        }
        """Suggest a classification type based on column name patterns.
        
        Used during dry-run mode to generate suggested classifications.
        Matches column name against configured patterns.
        
        Pattern matching rules:
        - First match wins (order matters)
        - Exclusion patterns are checked first
        - fnmatch syntax: * matches anything, ? matches single char
        
        Args:
            column_name: Name of the column to classify.
        
        Returns:
            Tuple of (type_name, matched_pattern) where:
            - type_name: Suggested type or default type
            - matched_pattern: Pattern that matched, or None if default
        
        Example:
            >>> classifier.suggest_type("EMAIL_ADDRESS")
            ('email', '*EMAIL*')
            >>> classifier.suggest_type("RANDOM_FIELD")
            ('superset', None)
        """
        column_upper = column_name.upper()
        
        # Check each type's patterns in configured order
        for type_name, patterns in self._patterns.items():
            # First check if column should be excluded from this type
            exclude_patterns = self._exclude_patterns.get(type_name, [])
            excluded = False
            for exclude_pattern in exclude_patterns:
                if fnmatch.fnmatch(column_upper, exclude_pattern.upper()):
                    self.logger.debug(
                        "Column '%s' excluded from type '%s' by pattern '%s'",
                        sanitize_for_log(column_name),
                        type_name,
                        exclude_pattern,
                    )
                    excluded = True
                    break
            
            if excluded:
                continue
            
            # Check inclusion patterns
            for pattern in patterns:
                if fnmatch.fnmatch(column_upper, pattern.upper()):
                    self.logger.debug(
                        "Column '%s' matched pattern '%s' for type '%s'",
                        sanitize_for_log(column_name),
                        pattern,
                        type_name,
                    )
                    return (type_name, pattern)
        
        # No pattern matched, return default
        return (self._default_type, None)
    
    def classify_columns(
        self,
        schema: str,
        table: str,
        columns: List[str],
        sample_data: Optional[Dict[str, List[str]]] = None,
        table_description: Optional[str] = None,
        column_descriptions: Optional[Dict[str, str]] = None,
        column_metadata: Optional[Dict[str, Dict]] = None,
        all_table_columns: Optional[List[str]] = None,
    ) -> Dict[str, Tuple[str, Optional[str]]]:
        """Classify multiple columns and return suggested types.
        
        Used during dry-run to generate classifications for all columns in a table.
        AI is aware of and respects explicit config classifications.
        
        Classification flow with AI awareness of config:
        1. EXPLICIT MAPPINGS (highest priority):
           - Checks column_classifications in db_config.yaml first
           - AI is NOT applied to these columns (config takes precedence)
           - Source: "explicit"
        
        2. AI CLASSIFICATION (only for columns without explicit config):
           - AI only classifies columns with no explicit config mapping
           - Validated against sample data (if provided)
           - If AI's result conflicts with sample data, falls back to patterns
           - Source: "ai" or "ai_validated"
        
        3. PATTERN MATCHING (fallback):
           - Uses classification_patterns from config
           - Tried if AI returns default type or if AI disabled
           - Source: pattern string (e.g., "*EMAIL*")
        
        4. DEFAULT TYPE (lowest priority):
           - Used if no other methods matched
           - Source: None
        
        Args:
            schema: Database schema name.
            table: Table name.
            columns: List of column names to classify.
            sample_data: Optional dict of column_name -> list of sample values.
                         Used to validate AI classifications. If AI classifies a column
                         but sample values violate that type's regex, falls back to patterns.
            table_description: Optional table comment from Oracle ALL_TAB_COMMENTS.
                               Provides context for AI classification.
            column_descriptions: Optional dict of column_name -> comment from Oracle ALL_COL_COMMENTS.
                                 Provides context for AI classification.
            column_metadata: Optional dict of column_name -> {data_type, length}.
                             Provides column type/length context for AI classification.
            all_table_columns: Optional list of ALL columns in table (for sibling context).
        
        Returns:
            Dictionary mapping column names to (type, source) tuples.
            Source can be: "explicit", "ai", "ai_validated", a pattern string, or None.
        
        Example:
            >>> classifier.classify_columns("HR", "EMPLOYEES", 
            ...     ["FIRST_NAME", "EMAIL", "NOTES"],
            ...     sample_data={"FIRST_NAME": ["John", "Jane"], "EMAIL": ["test@example.com"]},
            ...     table_description="Employee master data",
            ...     column_descriptions={"FIRST_NAME": "Employee's first/given name"})
            {
                'FIRST_NAME': ('person_name', 'ai_validated'),
                'EMAIL': ('email', '*EMAIL*'),
                'NOTES': ('superset', None),
            }
            
        Note:
            Columns with explicit config mappings (column_classifications in db_config.yaml)
            are never passed to AI for classification. This ensures AI respects your
            configuration and doesn't override explicit mappings.
        """
        results = {}
        columns_needing_classification = []
        
        # First pass: check for explicit classifications in config
        # AI will only be applied to columns without explicit config mappings
        # This ensures AI respects your column_classifications in db_config.yaml
        for column in columns:
            key = f"{schema}.{table}.{column}"
            if self._normalize_case:
                key = key.upper()
            
            if key in self._classifications:
                results[column] = (self._classifications[key], "explicit")
            else:
                columns_needing_classification.append(column)
        
        # Second pass: try AI classification for remaining columns
        ai_results = {}
        if self._ai_classifier and columns_needing_classification:
            try:
                ai_results = self._ai_classifier.classify_columns(
                    columns_needing_classification,
                    context=f"{schema}.{table}",
                    table_description=table_description,
                    column_descriptions=column_descriptions,
                    column_metadata=column_metadata,
                    all_table_columns=all_table_columns,
                )
                self.logger.debug(
                    "AI classified %d/%d columns for %s.%s",
                    len(ai_results),
                    len(columns_needing_classification),
                    schema,
                    table,
                )
            except Exception as e:
                self.logger.warning(
                    "AI classification failed for %s.%s: %s. Falling back to patterns.",
                    schema,
                    table,
                    str(e),
                )
        
        # Third pass: apply AI results with sample validation, or fall back to pattern matching
        for column in columns_needing_classification:
            if column in ai_results:
                ai_type = ai_results[column]
                
                # If AI returned the default type (superset), skip AI and try patterns first
                # This ensures pattern matching gets a chance for columns like ADDRESSLINE1 -> address
                if ai_type == self._default_type:
                    self.logger.debug(
                        "AI returned default type '%s' for column '%s', trying pattern matching first",
                        ai_type,
                        column,
                    )
                    pattern_result = self.suggest_type(column)
                    if pattern_result[1] is not None:  # Pattern matched
                        results[column] = pattern_result
                        self.logger.debug(
                            "Pattern matched for column '%s' -> '%s' (pattern: %s)",
                            column,
                            pattern_result[0],
                            pattern_result[1],
                        )
                        continue
                    # No pattern matched either, fall through to use AI's superset
                
                # Validate AI returned a valid type
                if ai_type not in self._valid_types:
                    self.logger.debug(
                        "AI returned invalid type '%s' for column '%s', using pattern matching",
                        ai_type,
                        column,
                    )
                else:
                    # If we have sample data and pattern builder, validate AI classification
                    if self._should_validate_ai_classification(column, ai_type, sample_data):
                        is_valid, violation_count, violation_chars = self._validate_ai_classification(
                            column, ai_type, sample_data
                        )
                        if is_valid:
                            results[column] = (ai_type, "ai_validated")
                            self.logger.debug(
                                "AI classification validated for column '%s' -> '%s'",
                                column,
                                ai_type,
                            )
                            continue
                        else:
                            # Validation failed - check if pattern gives same semantic type
                            pattern_result = self.suggest_type(column)
                            pattern_type = pattern_result[0]
                            
                            if pattern_type == ai_type or (pattern_result[1] is not None and pattern_type != self._default_type):
                                # Pattern confirms the semantic type (or gives another specific type)
                                # Keep the semantic type but log the data quality issue
                                chosen_type = pattern_type if pattern_result[1] is not None else ai_type
                                source = f"semantic_with_violations:{pattern_result[1] or 'ai'}"
                                results[column] = (chosen_type, source)
                                self.logger.warning(
                                    "Column '%s' semantically matches type '%s' but has data quality issues: "
                                    "%d/%d samples had violations. Violation chars: %s",
                                    column,
                                    chosen_type,
                                    violation_count,
                                    len(sample_data.get(column, [])) if sample_data else 0,
                                    sorted(violation_chars) if violation_chars else "unknown",
                                )
                                continue
                            else:
                                # Neither AI nor pattern gives a specific type, fall back
                                self.logger.info(
                                    "AI classification '%s' for column '%s' failed validation "
                                    "(%d/%d samples had violations), using pattern fallback",
                                    ai_type,
                                    column,
                                    violation_count,
                                    len(sample_data.get(column, [])) if sample_data else 0,
                                )
                    else:
                        # No validation possible, accept AI result
                        results[column] = (ai_type, "ai")
                        continue
            
            # Fall back to pattern-based suggestion
            results[column] = self.suggest_type(column)
        
        return results
    
    def _should_validate_ai_classification(
        self,
        column: str,
        ai_type: str,
        sample_data: Optional[Dict[str, List[str]]],
    ) -> bool:
        """Check if we should validate an AI classification against sample data.
        
        Returns True if:
        - ai_validation_sample_rows > 0
        - pattern_builder is available
        - sample_data contains values for this column
        """
        if self._ai_validation_sample_rows <= 0:
            return False
        if self._pattern_builder is None:
            return False
        if not sample_data or column not in sample_data:
            return False
        if not sample_data[column]:
            return False
        return True
    
    def _validate_ai_classification(
        self,
        column: str,
        ai_type: str,
        sample_data: Optional[Dict[str, List[str]]],
    ) -> Tuple[bool, int, Set[str]]:
        """Validate AI classification against sample data.
        
        Args:
            column: Column name.
            ai_type: AI-suggested type.
            sample_data: Dict of column_name -> list of sample values.
        
        Returns:
            Tuple of (is_valid, violation_count, violation_chars).
            is_valid is True if violation rate is within threshold.
            violation_chars is the set of unique violation characters found.
        """
        if not sample_data or column not in sample_data:
            return (True, 0, set())  # No data to validate against, accept
        
        samples = sample_data[column][:self._ai_validation_sample_rows]
        if not samples:
            return (True, 0, set())
        
        violation_count = 0
        all_violation_chars: Set[str] = set()
        for value in samples:
            if value is None or value == "":
                continue
            
            # Check if value has violations against the AI-suggested type
            violations = self._pattern_builder.find_violation_chars(str(value), ai_type)
            if violations:
                violation_count += 1
                all_violation_chars.update(violations)
        
        # Use configurable threshold (default 10%)
        non_empty_samples = len([s for s in samples if s is not None and s != ""])
        if non_empty_samples == 0:
            return (True, 0, set())
        
        violation_rate = violation_count / non_empty_samples
        is_valid = violation_rate <= self._ai_validation_threshold
        
        return (is_valid, violation_count, all_violation_chars)
    
    def is_valid_type(self, type_name: str) -> bool:
        """Check if a type name is valid.
        
        Args:
            type_name: Type name to validate.
        
        Returns:
            True if type is defined in configuration.
        """
        return type_name in self._valid_types
    
    def get_valid_types(self) -> List[str]:
        """Get list of all valid type names.
        
        Returns:
            Sorted list of valid type names.
        """
        return sorted(self._valid_types)
    
    def get_classification_key(
        self,
        schema: str,
        table: str,
        column: str,
    ) -> str:
        """Build a classification key for a column.
        
        Args:
            schema: Database schema name.
            table: Table name.
            column: Column name.
        
        Returns:
            Classification key in format SCHEMA.TABLE.COLUMN.
        """
        key = f"{schema}.{table}.{column}"
        if self._normalize_case:
            key = key.upper()
        return key
    
    def get_statistics(self) -> Dict[str, Any]:
        """Get classification statistics.
        
        Returns:
            Dictionary with classification statistics:
            - total_explicit: Number of explicit classifications
            - by_type: Count of classifications per type
            - pattern_count: Number of patterns per type
        """
        by_type: Dict[str, int] = {}
        for col_type in self._classifications.values():
            by_type[col_type] = by_type.get(col_type, 0) + 1
        
        pattern_count = {
            type_name: len(patterns)
            for type_name, patterns in self._patterns.items()
        }
        
        return {
            "total_explicit": len(self._classifications),
            "by_type": by_type,
            "pattern_count": pattern_count,
            "valid_types": list(self._valid_types),
        }
