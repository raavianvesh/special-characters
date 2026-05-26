"""Table-level validation processing."""

import copy
import csv
import logging
import os
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from fnmatch import fnmatch
from pathlib import Path
from threading import Lock
from typing import Any, Dict, List, Optional, Set, Tuple

from tqdm import tqdm

from .constants import (
    TIME_UNIT_MULTIPLIERS,
    EXPONENTIAL_BACKOFF_BASE,
)
from .filters import FilterService
from .oracle_connection import OracleConnection
from .writers import CSVWriter
from .pub_sub import (
    get_global_publisher,
    ExclusionSubscriber,
    PerformanceChangeEvent,
    ConfigSubscriber,
    FilteringReloadEvent,
    ColumnTypesReloadEvent,
    PerformanceReloadEvent,
)

# Column type-based validation components
from .column_classifier import ColumnClassifier
from .metadata_manager import MetadataManager
from .pattern_builder import PatternBuilder as TypePatternBuilder
from .table_timeout_manager import get_table_timeout_manager


class TableProcessor:
    """Validates a single table and writes per-table CSV output.
    
    Uses column-type validation where each column type has its own
    allowed character set defined in the column_types configuration.
    """

    def __init__(
        self,
        conn: OracleConnection,
        config: dict,
        output_dir: Path,
        run_ts: str,
        lock: Lock,
        sample_rows: List[dict],
        sample_counts: Dict[Tuple[str, str, str], int],
        global_violations: Optional[Dict[str, Dict[str, int]]] = None,
        show_progress: bool = True,
        progress_position: int = 0,
        column_classifier: Optional[ColumnClassifier] = None,
        type_pattern_builder: Optional[TypePatternBuilder] = None,
        extraction_mode: bool = False,
        classification_mode: str = "overwrite",
        state_manager = None,
        schema_name: Optional[str] = None,
        database_alias: Optional[str] = None,
        on_abort_cleanup: Optional[callable] = None,
    ) -> None:
        """Initialize table processor with connection and configuration.

        Args:
            conn: Active Oracle database connection
            config: Application configuration dictionary
            output_dir: Directory for CSV output files
            run_ts: Timestamp string for this validation run
            lock: Thread lock for shared resource access
            sample_rows: Shared list for sample violations
            sample_counts: Shared counter for samples per column
            global_violations: Shared dict for aggregating violations across all tables
            show_progress: Whether to show progress bar
            progress_position: Position for progress bar (for nested bars)
            column_classifier: Classifier for column-type validation (required)
            type_pattern_builder: Pattern builder for type-based validation (required)
            extraction_mode: If True, only extract metadata (no validation)
            state_manager: StateManager for tracking processed tables (optional)
            schema_name: Schema name for state tracking (optional)
            database_alias: Database alias for multi-database support (optional, defaults to 'default_database')
            on_abort_cleanup: Callback function to clean up artifacts when table is aborted (optional)
        """
        self.conn = conn
        self.config = config
        self.output_dir = output_dir
        self.run_ts = run_ts
        self.lock = lock
        self.sample_rows = sample_rows
        self.sample_counts = sample_counts
        self.global_violations = global_violations if global_violations is not None else {}
        self.show_progress = show_progress
        self.progress_position = progress_position
        self.logger = logging.getLogger(__name__)
        
        # State tracking support
        self.state_manager = state_manager
        self.schema_name = schema_name
        self.database_alias = database_alias or "default_database"
        
        # Hot-reload cleanup callback for when table is aborted
        self.on_abort_cleanup = on_abort_cleanup
        
        # Column-type validation support
        self.column_classifier = column_classifier
        self.type_pattern_builder = type_pattern_builder
        self.extraction_mode = extraction_mode
        self.classification_mode = classification_mode
        
        # Set pattern builder on column classifier for AI validation
        if self.column_classifier is not None and self.type_pattern_builder is not None:
            self.column_classifier.set_pattern_builder(self.type_pattern_builder)
        
        # AI validation sample row count from classification config
        classification_config = self.config.get("classification", {})
        self.ai_validation_sample_rows = classification_config.get("ai_validation_sample_rows", 1000)
        
        # Compile sensitive patterns for redaction if enabled
        self.redact_enabled = self.config.get("extraction", {}).get("redact_sensitive_patterns", False)
        self.sensitive_patterns = []
        if self.redact_enabled:
            try:
                patterns_config = self.config.get("extraction", {}).get("sensitive_patterns", [])
                for pattern_def in patterns_config:
                    if isinstance(pattern_def, dict) and "pattern" in pattern_def:
                        pattern_name = pattern_def.get("name", "unknown")
                        try:
                            compiled = re.compile(pattern_def["pattern"], re.IGNORECASE)
                            self.sensitive_patterns.append((pattern_name, compiled))
                        except re.error as e:
                            self.logger.warning(
                                "Invalid regex pattern for %s: %s",
                                pattern_name,
                                str(e),
                            )
            except Exception as e:
                self.logger.warning(
                    "Failed to compile sensitive patterns: %s",
                    str(e),
                )
        
        # Metadata manager for writing YAML metadata files (dry-run mode)
        self.metadata_manager = MetadataManager(str(output_dir))
        
        # Validate column-type validation components are properly initialized
        self.use_column_types = (
            column_classifier is not None 
            and type_pattern_builder is not None
            and self.config.get("column_types") is not None
        )
        if not self.use_column_types:
            self.logger.warning(
                "Column-type validation not fully configured. "
                "Ensure column_types, column_classifier, and type_pattern_builder are provided."
            )

        performance = self.config.get("performance", {})
        dry_run_config = self.config.get("dry_run", {})
        
        # Load performance tuning config (with fallback to dict format for backwards compatibility)
        perf_tuning = self.config.get("performance_tuning", {})
        if isinstance(perf_tuning, dict):
            # Backwards compatibility: if config["performance_tuning"] is a dict
            self.batch_size = perf_tuning.get("batch_size", performance.get("batch_size", 5000))
            self.max_sample_rows_global = perf_tuning.get("max_sample_rows_global", performance.get("max_sample_rows_global", 100000))
            self.max_clob_read_iterations = perf_tuning.get("max_clob_read_iterations", performance.get("max_clob_read_iterations", 10000))
            self.state_update_frequency = perf_tuning.get("state_update_frequency", 1000)
            self.max_clob_read_size_mb = perf_tuning.get("max_clob_read_size_mb", 1.0)
            self.clob_chunk_size_kb = perf_tuning.get("clob_chunk_size_kb", 64)
        else:
            # Pydantic model format
            self.batch_size = perf_tuning.batch_size if hasattr(perf_tuning, 'batch_size') else 5000
            self.max_sample_rows_global = perf_tuning.max_sample_rows_global if hasattr(perf_tuning, 'max_sample_rows_global') else 100000
            self.max_clob_read_iterations = perf_tuning.max_clob_read_iterations if hasattr(perf_tuning, 'max_clob_read_iterations') else 10000
            self.state_update_frequency = perf_tuning.state_update_frequency if hasattr(perf_tuning, 'state_update_frequency') else 1000
            self.max_clob_read_size_mb = perf_tuning.max_clob_read_size_mb if hasattr(perf_tuning, 'max_clob_read_size_mb') else 1.0
            self.clob_chunk_size_kb = perf_tuning.clob_chunk_size_kb if hasattr(perf_tuning, 'clob_chunk_size_kb') else 64
        
        self.dry_run = bool(dry_run_config.get("enabled", False))
        self.classification_validation_sample_percentage = int(
            dry_run_config.get("classification_validation_sample_percentage", 1)
        )
        
        # Load per-table parallel chunk processing configuration
        self.large_table_threshold_rows = int(
            self.config.get("large_table_threshold_rows", 100000)
        )
        self.per_table_chunk_workers = int(
            self.config.get("per_table_chunk_workers", 4)
        )
        self.logger.debug(
            "Per-table chunk processing enabled: threshold=%d rows, workers=%d",
            self.large_table_threshold_rows,
            self.per_table_chunk_workers
        )
        
        # Performance metrics tracking
        self.column_metrics: Dict[str, Dict[str, Any]] = {}  # {column_name: {timing, rows, violations}}
        
        # Classification info cache for metadata writing
        self._last_classification_info: Dict[str, Any] = {}
        
        # Dry-run specific settings - ONLY read when dry_run is enabled
        if self.dry_run:
            self.sample_limit = int(dry_run_config.get("sample_limit_per_column", 5))
            self.snippet_length = int(dry_run_config.get("snippet_length", 3))
            
            # Support both nested and flat sampling config formats
            sampling_config = dry_run_config.get("sampling", {})
            if isinstance(sampling_config, dict):
                self.sample_percentage = sampling_config.get("sample_percentage", 5)
                self.sample_size = sampling_config.get("sample_size", 100000)
            else:
                # Fallback for flat format
                self.sample_percentage = dry_run_config.get("sample_percentage", DEFAULT_DRY_RUN_SAMPLE_PERCENTAGE)
                self.sample_size = dry_run_config.get("sample_size", DEFAULT_DRY_RUN_SAMPLE_SIZE)
            
            # Sampling is enabled in dry_run mode
            self.enable_sampling = True
        else:
            # Not in dry_run mode - set defaults (these won't be used)
            self.sample_limit = 0
            self.snippet_length = 0
            self.sample_percentage = 0
            self.sample_size = 0
            self.enable_sampling = False
        
        self.max_violations = performance.get("max_violations_per_table", 0)
        self.skip_under_rows = performance.get("skip_tables_under_rows", 0)
        
        # Dynamic exclusion support: Create immutable config snapshot for this thread
        self.config_snapshot = copy.deepcopy(config)
        
        # Subscribe to table exclusion events
        self.exclusion_subscriber = ExclusionSubscriber(
            schema=self.schema_name or "GLOBAL",
            callback=self._on_exclusion_received
        )
        publisher = get_global_publisher()
        publisher.subscribe(self.exclusion_subscriber)
        self.logger.debug("Subscribed to exclusion events for schema %s", self.schema_name)
        
        # Subscribe to performance setting change events
        publisher.subscribe_to_performance(self._on_performance_changed)
        self.logger.debug("Subscribed to performance change events")
        
        # Track performance setting change frequency (thread-safe)
        self._perf_change_count = {}  # {setting_name: count}
        self._perf_lock = Lock()  # Lock for thread-safe performance setting updates
        
        # =================================================================
        # HOT-RELOAD CONFIG SUBSCRIPTION
        # =================================================================
        # Subscribe to configuration reload events for live config updates.
        # Each TableProcessor maintains its own config references, updated
        # atomically when events are published from the main thread.
        #
        # Abort check frequency: how often to check if table was excluded during processing
        # Default: 500 rows (can be changed via performance_tuning.abort_check_frequency)
        self._abort_check_frequency = self.config.get("performance_tuning", {}).get("abort_check_frequency", 500)
        
        # Store live filtering config reference (updated via pub/sub events)
        # This is separate from config_snapshot to allow hot-reload updates
        self._live_filtering_config = self.config.get("filtering", {})
        
        # Flag to track if table has been excluded via hot-reload
        self._table_excluded_by_hotreload = False
        
        # Subscribe to config reload events
        self._config_subscriber = ConfigSubscriber()
        self._config_subscriber.on_filtering_reload(self._on_filtering_reload)
        self._config_subscriber.on_column_types_reload(self._on_column_types_reload)
        self._config_subscriber.on_performance_reload(self._on_performance_reload)
        self.logger.debug("Subscribed to config reload events for hot-reload support")
    
    def _get_validation_timestamp(self) -> str:
        """Get current timestamp respecting the configured timezone.
        
        Uses the timezone setting from output configuration:
        - "local": Uses the machine's local timezone
        - Specific timezone: Uses pytz to convert to that timezone
        
        Returns:
            ISO format timestamp string with timezone information.
        """
        from datetime import datetime
        try:
            import pytz
        except ImportError:
            # Fallback if pytz not available
            return datetime.now().isoformat()
        
        output_config = self.config.get("output", {})
        timezone_str = output_config.get("timezone", "local")
        
        if timezone_str.lower() == "local":
            # Use the machine's local timezone
            return datetime.now().astimezone().isoformat()
        else:
            # Use specified timezone
            try:
                tz = pytz.timezone(timezone_str)
                return datetime.now(tz).isoformat()
            except pytz.exceptions.UnknownTimeZoneError:
                self.logger.warning(
                    "Invalid timezone '%s' in config, falling back to local timezone",
                    timezone_str
                )
                return datetime.now().astimezone().isoformat()
    
    def _redact_snippet(self, snippet: str) -> str:
        """Redact sensitive patterns from a sample snippet.
        
        Replaces detected SSN, email, phone, dates, and credit card patterns
        with [REDACTED] placeholder to protect privacy in sample data.
        
        Args:
            snippet: Text snippet to redact.
        
        Returns:
            Redacted snippet with sensitive patterns replaced.
        """
        if not self.redact_enabled or not snippet:
            return snippet
        
        redacted = snippet
        for pattern_name, compiled_pattern in self.sensitive_patterns:
            try:
                redacted = compiled_pattern.sub("[REDACTED]", redacted)
            except Exception as e:
                self.logger.debug(
                    "Error applying redaction pattern %s: %s",
                    pattern_name,
                    str(e),
                )
        
        return redacted
    
    def _get_column_type(self, table_name: str, column_name: str) -> str:
        """Get the classification type for a column.
        
        Args:
            table_name: Name of the table.
            column_name: Name of the column.
        
        Returns:
            Classification type (e.g., "person_name", "superset").
        """
        if self.column_classifier is None:
            return "superset"
        
        return self.column_classifier.get_type(
            self.conn.schema,
            table_name,
            column_name,
        )
    
    def _is_char_disallowed(
        self,
        char: str,
        column_type: str,
    ) -> bool:
        """Check if a character is disallowed for a column type.
        
        Args:
            char: Single character to check.
            column_type: Classification type for the column.
        
        Returns:
            True if the character is NOT allowed (is a violation).
        """
        if self.type_pattern_builder is None:
            raise RuntimeError("type_pattern_builder is required but was not initialized")
        
        # Use type-specific allowed character set
        allowed_chars = self.type_pattern_builder.get_allowed_chars(column_type)
        if allowed_chars is None:
            # Unknown type - use superset as safe fallback
            allowed_chars = self.type_pattern_builder.get_allowed_chars("superset")
            if allowed_chars is None:
                # No superset defined - treat all special characters as disallowed
                return not char.isalnum() and not char.isspace()
        
        return char not in allowed_chars
    
    def _check_char_with_pattern_id(
        self,
        char: str,
        column_type: str,
    ) -> Tuple[bool, Optional[str]]:
        """Check if a character is disallowed and get the pattern_id that matched.
        
        Supports multi-pattern validation with OR-logic:
        - Iterate patterns in order
        - If ANY pattern matches (character is allowed), return (False, None) - row is valid
        - If NO pattern matches (character not allowed), return (True, None) - violation (no pattern matched)
        
        Args:
            char: Single character to check.
            column_type: Classification type for the column.
        
        Returns:
            Tuple of (is_violation, pattern_id):
            - (False, None): Character is allowed (matches at least one pattern)
            - (True, None): Character is a violation (doesn't match any allowed pattern)
        """
        if self.type_pattern_builder is None:
            raise RuntimeError("type_pattern_builder is required but was not initialized")
        
        # Check if this type has multi-pattern mode
        patterns = self.type_pattern_builder.get_patterns(column_type)
        if patterns:
            # Multi-pattern mode: apply OR-logic
            # If ANY pattern matches the character, it's allowed (not a violation)
            for pattern, pattern_id in patterns:
                # Pattern matches characters that ARE ALLOWED in the character class
                if pattern.match(char):
                    # Character is allowed by this pattern, no violation
                    return (False, None)
            # No pattern matched, character is not in any allowed set - this is a violation
            # Return None as pattern_id since character violates all patterns
            return (True, None)
        else:
            # Legacy single-pattern mode: use allowed_chars
            allowed_chars = self.type_pattern_builder.get_allowed_chars(column_type)
            if allowed_chars is None:
                # Unknown type - use superset as safe fallback
                allowed_chars = self.type_pattern_builder.get_allowed_chars("superset")
                if allowed_chars is None:
                    # No superset defined - treat all special characters as disallowed
                    is_violation = not char.isalnum() and not char.isspace()
                    pattern_id = "default" if is_violation else None
                    return (is_violation, pattern_id)
            
            is_violation = char not in allowed_chars
            # For legacy mode, use column_type as pattern_id
            pattern_id = column_type if is_violation else None
            return (is_violation, pattern_id)
    
    def _build_column_types_map(
        self,
        table_name: str,
        text_columns: List[str],
    ) -> Dict[str, str]:
        """Build a map of column names to their classification types.
        
        Args:
            table_name: Name of the table.
            text_columns: List of text column names.
        
        Returns:
            Dictionary mapping column names to their types.
        """
        if not self.use_column_types:
            # Not using column types, all columns get default
            return {col: "superset" for col in text_columns}

        # Defensive: should not happen if use_column_types is True, but be safe
        if self.column_classifier is None:
            self.logger.warning(
                "Column classifier is None but column_types are configured. Falling back to default."
            )
            return {col: "superset" for col in text_columns}
        
        # During dry-run/extraction or if AI is enabled, use AI classification
        if self.dry_run or self.extraction_mode or (hasattr(self.column_classifier, '_use_ai') and self.column_classifier._use_ai):
            # Fetch sample data for AI classification validation
            sample_data = None
            if self.ai_validation_sample_rows > 0:
                sample_data = self._fetch_ai_validation_samples(table_name, text_columns)
            
            # Fetch table and column descriptions for AI context
            table_description = None
            column_descriptions = None
            column_metadata = None
            try:
                table_description = self.conn.get_table_comment(table_name)
                column_descriptions = self.conn.get_column_comments(table_name)
                column_metadata = self.conn.get_column_metadata(table_name)
                if table_description or column_descriptions or column_metadata:
                    self.logger.debug(
                        "Fetched context for %s: table_desc=%s, col_descs=%d, col_meta=%d",
                        table_name,
                        "yes" if table_description else "no",
                        len(column_descriptions) if column_descriptions else 0,
                        len(column_metadata) if column_metadata else 0,
                    )
            except Exception as e:
                self.logger.debug("Could not fetch descriptions for %s: %s", table_name, e)
            
            # Store metadata for YAML output
            self._last_table_description = table_description
            self._last_column_descriptions = column_descriptions
            self._last_column_metadata = column_metadata
            
            # Get all columns in table for sibling context (not just text columns)
            all_table_columns = None
            try:
                # Use the text_columns we already have - they're the relevant ones
                # For sibling context, we show the columns being classified
                all_table_columns = text_columns
            except Exception as e:
                self.logger.debug("Could not get all columns for %s: %s", table_name, e)
            
            suggestions = self.column_classifier.classify_columns(
                self.conn.schema,
                table_name,
                text_columns,
                sample_data=sample_data,
                table_description=table_description,
                column_descriptions=column_descriptions,
                column_metadata=column_metadata,
                all_table_columns=all_table_columns,
            )
            # Store full classification info (type + source) for metadata writing
            self._last_classification_info = suggestions
            return {col: typ for col, (typ, _) in suggestions.items()}

        # Fall back to get_type (pattern-based or explicit classification)
        return {
            col: self._get_column_type(table_name, col)
            for col in text_columns
        }
    
    def _fetch_ai_validation_samples(
        self,
        table_name: str,
        text_columns: List[str],
    ) -> Dict[str, List[str]]:
        """Fetch sample data for AI classification validation.
        
        Args:
            table_name: Name of the table.
            text_columns: List of text column names.
        
        Returns:
            Dictionary mapping column names to lists of sample values.
        """
        sample_data: Dict[str, List[str]] = {col: [] for col in text_columns}
        
        try:
            # Build query to fetch limited sample rows
            schema_quoted = self.conn.quote_identifier(self.conn.schema)
            table_quoted = self.conn.quote_identifier(table_name)
            qualified_table = f"{schema_quoted}.{table_quoted}"
            columns_csv = ", ".join(self.conn.quote_identifier(col) for col in text_columns)
            
            # Use ROWNUM for simple limit (faster than SAMPLE for small counts)
            sql = f"SELECT {columns_csv} FROM {qualified_table} WHERE ROWNUM <= {self.ai_validation_sample_rows}"
            
            self.logger.debug(
                "Fetching %d sample rows from %s.%s for AI validation",
                self.ai_validation_sample_rows,
                self.conn.schema,
                table_name,
            )
            
            rows_iterator = self.conn.query_batched(sql, batch_size=self.ai_validation_sample_rows, timeout_seconds=300)
            
            for row in rows_iterator:
                for col_name, raw_value in zip(text_columns, row):
                    if raw_value is None or raw_value == "":
                        continue
                    
                    # Decode value
                    if isinstance(raw_value, bytes):
                        try:
                            value = raw_value.decode("utf-8")
                        except UnicodeDecodeError:
                            value = raw_value.decode("latin-1", errors="replace")
                    else:
                        value = str(raw_value)
                    
                    sample_data[col_name].append(value)
            
            self.logger.debug(
                "Fetched AI validation samples for %s.%s: %s",
                self.conn.schema,
                table_name,
                {col: len(vals) for col, vals in sample_data.items()},
            )
            
        except Exception as e:
            self.logger.warning(
                "Failed to fetch AI validation samples for %s.%s: %s",
                self.conn.schema,
                table_name,
                str(e),
            )
        
        return sample_data

    def _write_minimal_table_metadata(
        self,
        table_name: str,
        column_types_map: Dict[str, str],
        column_stats: Optional[Dict[str, Dict[str, int]]] = None,
        validation_start_time: Optional[str] = None,
        validation_end_time: Optional[str] = None,
        last_validation_timestamp: Optional[str] = None,
    ) -> None:
        """Write minimal per-table metadata (column -> classification_type).
        
        Args:
            table_name: Name of the table.
            column_types_map: Map of column -> type.
            column_stats: Optional dict of column -> {sample_rows_scanned, sample_rows_with_violations}.
            validation_start_time: Optional ISO format timestamp when validation started.
            validation_end_time: Optional ISO format timestamp when validation completed.
            last_validation_timestamp: Optional ISO format timestamp of latest validation attempt.
        """
        try:
            # Get classification info (includes source: ai, pattern, explicit)
            classification_info = getattr(self, '_last_classification_info', {})
            
            # Get stored metadata context
            table_description = getattr(self, '_last_table_description', None)
            column_descriptions = getattr(self, '_last_column_descriptions', None) or {}
            column_metadata = getattr(self, '_last_column_metadata', None) or {}
            
            minimal_columns = {}
            for col, col_type in column_types_map.items():
                # Include column_name explicitly for easier review
                col_meta = {
                    "column_name": col,
                    "classification_type": col_type,
                }
                
                # Include classification source (ai, explicit, or pattern matched)
                if col in classification_info:
                    _, source = classification_info[col]
                    if source:
                        col_meta["classification_source"] = source
                
                # Include column metadata (data_type, length) if available
                if col in column_metadata:
                    meta = column_metadata[col]
                    if meta.get('data_type'):
                        col_meta["data_type"] = meta['data_type']
                    if meta.get('length'):
                        col_meta["data_length"] = meta['length']
                
                # Include column description if available
                if col in column_descriptions:
                    col_meta["column_description"] = column_descriptions[col]
                
                # Include sample validation stats if present
                if column_stats and col in column_stats:
                    stats = column_stats[col]
                    rows_scanned = stats.get("sample_rows_scanned", 0)
                    rows_with_violations = stats.get("sample_rows_with_violations", 0)
                    col_meta["sample_rows_scanned"] = rows_scanned
                    col_meta["sample_rows_with_violations"] = rows_with_violations
                    # Mark as passed if no violations found
                    col_meta["sample_validation_passed"] = rows_with_violations == 0
                    
                    # Include sample violation characters if there were violations
                    if rows_with_violations > 0:
                        violation_chars = stats.get("sample_violation_chars", [])
                        if violation_chars:
                            col_meta["sample_violation_chars"] = violation_chars
                
                minimal_columns[col] = col_meta
            
            # Build metadata with optional table description
            metadata = {"columns": minimal_columns}
            if table_description:
                metadata["table_description"] = table_description
            
            self.metadata_manager.write_metadata(
                self.conn.schema,
                table_name,
                metadata,
                validation_start_time=validation_start_time,
                validation_end_time=validation_end_time,
                last_validation_timestamp=last_validation_timestamp,
            )
            
            # Clear the classification info and metadata after use
            self._last_classification_info = {}
            self._last_table_description = None
            self._last_column_descriptions = None
            self._last_column_metadata = None
        except Exception as e:
            self.logger.warning(
                "Failed to write minimal metadata for %s.%s: %s",
                self.conn.schema,
                table_name,
                e,
            )
    
    def _validate_dry_run_samples(
        self,
        table_name: str,
        text_columns: List[str],
        column_types_map: Dict[str, str],
    ) -> Dict[str, Dict[str, int]]:
        """Validate sampled rows to confirm column classifications.
        
        Uses classification_validation_sample_percentage from dry_run config
        to determine what percentage of rows to check.
        
        Args:
            table_name: Name of the table.
            text_columns: List of text column names.
            column_types_map: Map of column -> classification type.
        
        Returns:
            Dictionary of column -> {sample_rows_scanned, sample_rows_with_violations}.
        """
        # Initialize stats for all columns upfront (before any early returns)
        column_stats: Dict[str, Dict[str, int]] = {}
        for col_name in text_columns:
            column_stats[col_name] = {"sample_rows_scanned": 0, "sample_rows_with_violations": 0}
        
        # Defensive check - column-type validation should always be configured
        if not self.use_column_types or self.type_pattern_builder is None:
            self.logger.warning("Column-type validation not properly initialized, skipping sample validation")
            return column_stats
        
        # Skip if sample percentage is 0 (Oracle SAMPLE(0) is invalid)
        if self.classification_validation_sample_percentage <= 0:
            self.logger.debug(
                "Skipping sample validation for %s.%s (sample_percentage=%d)",
                self.conn.schema,
                table_name,
                self.classification_validation_sample_percentage,
            )
            return column_stats
        
        try:
            row_count = self.conn.get_row_count(table_name)
            if row_count == 0:
                self.logger.debug("Table %s.%s is empty, no sample validation performed", self.conn.schema, table_name)
                return column_stats
            
            # Query with configurable sample percentage
            schema_quoted = self.conn.quote_identifier(self.conn.schema)
            table_quoted = self.conn.quote_identifier(table_name)
            qualified_table = f"{schema_quoted}.{table_quoted}"
            columns_csv = ", ".join(self.conn.quote_identifier(col) for col in text_columns)
            
            sql = f"SELECT {columns_csv} FROM {qualified_table} SAMPLE({self.classification_validation_sample_percentage})"
            
            self.logger.debug(
                "Sampling %d%% of %d rows from %s.%s for classification validation",
                self.classification_validation_sample_percentage,
                row_count,
                self.conn.schema,
                table_name,
            )
            
            try:
                rows_iterator = self.conn.query_batched(sql, batch_size=self.batch_size, limit=None, timeout_seconds=600)
            except Exception as e:
                error_msg = str(e)
                if "ORA-00942" in error_msg:
                    self.logger.warning("Table became inaccessible during sampling: %s", table_name)
                    return column_stats
                raise
            
            # Track violations per column per row
            for row in rows_iterator:
                for col_name, raw_value in zip(text_columns, row):
                    stats = column_stats[col_name]
                    # Count each row examined for this column (whether value is null or not)
                    stats["sample_rows_scanned"] += 1
                    
                    if raw_value is None or raw_value == "":
                        continue
                    
                    # Decode value
                    value = raw_value
                    if isinstance(raw_value, bytes):
                        try:
                            value = raw_value.decode("utf-8")
                        except UnicodeDecodeError:
                            value = raw_value.decode("latin-1", errors="replace")
                    else:
                        value = str(raw_value)
                    
                    # Check violations against column type
                    col_type = column_types_map.get(col_name, "superset")
                    violations = self.type_pattern_builder.find_violation_chars(value, col_type)
                    
                    if violations:
                        stats["sample_rows_with_violations"] += 1
                        # Collect unique violation characters (limit from config)
                        display_config = self.config.get("display", {})
                        if isinstance(display_config, dict):
                            max_chars = display_config.get("max_sample_violation_chars", 20)
                        else:
                            max_chars = display_config.max_sample_violation_chars if hasattr(display_config, 'max_sample_violation_chars') else 20
                        
                        if "sample_violation_chars" not in stats:
                            stats["sample_violation_chars"] = set()
                        for char in violations:
                            if len(stats["sample_violation_chars"]) < max_chars:
                                # Store as Unicode code point representation for readability
                                stats["sample_violation_chars"].add(f"U+{ord(char):04X} ({repr(char)})")
            
            # Convert violation chars from set to sorted list for YAML output
            for col_name, stats in column_stats.items():
                if "sample_violation_chars" in stats:
                    stats["sample_violation_chars"] = sorted(stats["sample_violation_chars"])
            
            # Log results
            for col_name, stats in column_stats.items():
                col_type = column_types_map.get(col_name, "superset")
                rows_scanned = stats["sample_rows_scanned"]
                rows_with_violations = stats["sample_rows_with_violations"]
                violation_rate = (rows_with_violations / rows_scanned * 100) if rows_scanned > 0 else 0.0
                self.logger.info(
                    "Dry-run sample validation for %s.%s.%s (%s): %d/%d rows with violations (%.1f%%)",
                    self.conn.schema,
                    table_name,
                    col_name,
                    col_type,
                    rows_with_violations,
                    rows_scanned,
                    violation_rate,
                )
            
            return column_stats
            
        except Exception as e:
            self.logger.warning(
                "Failed to validate dry-run samples for %s.%s: %s",
                self.conn.schema,
                table_name,
                e,
            )
            return column_stats
    
    def _write_column_metrics(self, table_name: str, row_count: int) -> None:
        """Write column-level performance metrics to CSV.
        
        Args:
            table_name: Name of the table being processed
            row_count: Total row count for the table
        """
        if not self.column_metrics:
            return
        
        try:
            metrics_file = (
                self.output_dir 
                / self.conn.schema 
                / f"{table_name}_column_metrics.csv"
            )
            
            with open(metrics_file, "w", newline="", encoding="utf-8") as f:
                writer = csv.DictWriter(
                    f,
                    fieldnames=[
                        "column_name",
                        "column_type",
                        "rows_scanned",
                        "rows_with_violations",
                        "violation_rate_percent",
                        "validation_time_sec",
                        "rows_per_second",
                        "timestamp_et",
                    ],
                )
                writer.writeheader()
                
                for col_name, metrics in self.column_metrics.items():
                    rows_scanned = metrics.get("rows_scanned", 0)
                    violations = metrics.get("violations", 0)
                    # Guard against division by zero with minimum time threshold
                    validation_time = max(metrics.get("validation_time_sec", 0.0), 0.0001)
                    
                    violation_rate = (
                        (violations / rows_scanned * 100) if rows_scanned > 0 else 0
                    )
                    rows_per_sec = rows_scanned / validation_time
                    
                    writer.writerow({
                        "column_name": col_name,
                        "column_type": metrics.get("column_type", "superset"),
                        "rows_scanned": rows_scanned,
                        "rows_with_violations": violations,
                        "violation_rate_percent": round(violation_rate, 2),
                        "validation_time_sec": round(validation_time, 3),
                        "rows_per_second": round(rows_per_sec, 0),
                        "timestamp_et": self.run_ts,
                    })
            
            self.logger.info(
                "Wrote column metrics for table %s.%s (%d columns)",
                self.conn.schema,
                table_name,
                len(self.column_metrics),
            )
        except Exception as e:
            self.logger.error(
                "Failed to write column metrics for %s.%s: %s",
                self.conn.schema,
                table_name,
                e,
            )
    
    def _write_table_metadata(
        self,
        table_name: str,
        text_columns: List[str],
        row_count: int,
        column_types_map: Dict[str, str],
        validation_start_time: Optional[str] = None,
        validation_end_time: Optional[str] = None,
        last_validation_timestamp: Optional[str] = None,
    ) -> None:
        """Write metadata YAML file for a table.
        
        Creates a YAML file with metadata about the table including column
        classifications and types. This file serves as a reference for
        understanding the validation configuration.
        
        Args:
            table_name: Name of the table.
            text_columns: List of text column names.
            row_count: Total number of rows in the table.
            column_types_map: Map of column names to their classification types.
            validation_start_time: Optional ISO format timestamp when validation started.
            validation_end_time: Optional ISO format timestamp when validation completed.
            last_validation_timestamp: Optional ISO format timestamp of latest validation attempt.
        """
        try:
            # Build metadata structure for this table
            table_metadata = {
                "row_count": row_count,
                "text_columns": text_columns,
                "columns": {}
            }
            
            # Add column metadata
            for col_name in text_columns:
                col_type = column_types_map.get(col_name, "superset")
                table_metadata["columns"][col_name] = {
                    "classification_type": col_type,
                }
            
            # Write metadata YAML file (one file per table)
            self.metadata_manager.write_metadata(
                self.conn.schema,
                table_name,
                table_metadata,
                validation_start_time=validation_start_time,
                validation_end_time=validation_end_time,
                last_validation_timestamp=last_validation_timestamp,
            )
            
            self.logger.debug(
                "Wrote metadata for table %s.%s",
                self.conn.schema,
                table_name,
            )
        except Exception as e:
            self.logger.warning(
                "Failed to write metadata for %s.%s: %s",
                self.conn.schema,
                table_name,
                str(e),
            )

    def process(self, table_name: str) -> None:
        """Process and validate a single table for disallowed characters.

        Args:
            table_name: Name of the table to validate
        """
        # Progress bar uses stderr; logging configuration handles output separation
        try:
            self._process_table(table_name)
            # Mark table as processed in state manager if available
            if self.state_manager and self.schema_name:
                self.state_manager.mark_table_processed(self.schema_name, table_name)
        except Exception as e:
            # Mark table as failed in state manager if available
            if self.state_manager and self.schema_name:
                self.state_manager.mark_table_failed(self.schema_name, table_name, str(e))
            # Re-raise the exception so caller handles it
            raise
    
    def _get_safe_worker_count(self, table_name: str, requested_workers: int) -> int:
        """
        Determine safe number of worker threads based on available system resources.
        
        Checks CPU core availability and memory constraints to prevent over-allocation.
        Returns minimum of: requested workers, available CPU cores, memory budget.
        
        Strategy:
        1. Cap workers at available CPU cores (no point spawning more threads than cores)
        2. Check minimum memory threshold per worker (~100MB baseline per thread)
        3. Log resource availability for visibility
        
        Args:
            table_name: Name of table being processed (for logging context)
            requested_workers: Desired number of workers from configuration
        
        Returns:
            Safe worker count to allocate (minimum 1, maximum requested_workers)
        """
        try:
            # Get available CPU cores
            available_cores = os.cpu_count() or 1
            cpu_limited_workers = min(requested_workers, available_cores)
            
            # Memory threshold: approximately 100MB per worker thread as baseline
            # This accounts for thread stack space, temporary buffers, etc.
            memory_per_worker_mb = 100
            target_memory_mb = cpu_limited_workers * memory_per_worker_mb
            
            # Try to get available memory (Windows supports this via WMI, Unix via /proc)
            # For safety, assume 1GB available on Windows if we can't detect
            available_memory_mb = 1024
            
            try:
                import psutil
                available_memory_mb = psutil.virtual_memory().available // (1024 * 1024)
            except ImportError:
                # psutil not available, use fallback estimation
                try:
                    # Unix/Linux only
                    import resource
                    soft_limit = resource.getrlimit(resource.RLIMIT_AS)[0]
                    if soft_limit != resource.RLIM_INFINITY:
                        available_memory_mb = soft_limit // (1024 * 1024)
                except (ImportError, AttributeError):
                    # Windows or resource module not available
                    # Use conservative estimate and proceed
                    available_memory_mb = 512  # Conservative fallback
            
            # Adjust workers if memory is constrained
            memory_limited_workers = max(1, available_memory_mb // memory_per_worker_mb)
            safe_workers = min(cpu_limited_workers, memory_limited_workers)
            
            # Log resource assessment (thread-safe atomic log)
            if safe_workers < requested_workers:
                self.logger.info(
                    "Resource-aware worker adjustment for %s: "
                    "requested=%d, available_cores=%d, available_memory=%dMB, safe_workers=%d",
                    table_name, requested_workers, available_cores, available_memory_mb, safe_workers
                )
            else:
                self.logger.debug(
                    "Resource check for %s: "
                    "requested=%d, available_cores=%d, available_memory=%dMB, safe_workers=%d",
                    table_name, requested_workers, available_cores, available_memory_mb, safe_workers
                )
            
            return max(1, safe_workers)
        
        except Exception as e:
            # If resource detection fails, fall back to requested count with warning
            self.logger.warning(
                "Failed to determine safe worker count for %s: %s. Using requested=%d",
                table_name, str(e), requested_workers
            )
            return requested_workers
    
    def _split_table_into_chunks(
        self,
        table_name: str,
        row_count: int,
        pk_columns: List[str],
        ordering_column: Optional[str] = None
    ) -> List[Tuple[Optional[Any], Optional[Any]]]:
        """
        Split a large table into chunks based on primary key or ordering column ranges.
        
        For tables with a chronological ordering column, chunks are calculated by:
        1. Dividing total rows by number of workers to get chunk_size
        2. Calculating MIN and MAX values from ordering column
        3. Computing offset increment: (MAX - MIN) / num_chunks
        4. Returning chunk boundaries: [(min, min+offset), (min+offset, min+2*offset), ...]
        
        For tables with composite PKs, uses ROW_NUMBER offset ranges instead.
        
        Args:
            table_name: Name of the table
            row_count: Total number of rows in table
            pk_columns: List of primary key column names
            ordering_column: Optional chronological column for range-based splits
        
        Returns:
            List of (start_val, end_val) tuples for each chunk, or empty list if chunking not suitable
        """
        chunk_workers = self.per_table_chunk_workers
        if not pk_columns or chunk_workers <= 1 or row_count < self.large_table_threshold_rows:
            return []  # Don't chunk if not applicable
        
        if not ordering_column:
            self.logger.debug(
                "Table %s has %d rows but no ordering_column - cannot create value-based chunks",
                table_name, row_count
            )
            return []
        
        try:
            # Get MIN and MAX values from ordering column to calculate range
            schema_quoted = self.conn.quote_identifier(self.conn.schema)
            table_quoted = self.conn.quote_identifier(table_name)
            ordering_col_quoted = self.conn.quote_identifier(ordering_column)
            
            sql_min_max = f"""
            SELECT MIN({ordering_col_quoted}) as min_val, MAX({ordering_col_quoted}) as max_val
            FROM {schema_quoted}.{table_quoted}
            """
            
            result = self.conn.cursor.execute(sql_min_max).fetchone()
            if not result:
                self.logger.debug(
                    "Could not determine MIN/MAX for ordering_column '%s' in table %s",
                    ordering_column, table_name
                )
                return []
            
            min_val, max_val = result[0], result[1]
            if min_val is None or max_val is None:
                self.logger.debug(
                    "Ordering column '%s' contains NULL values - cannot create value-based chunks for %s",
                    ordering_column, table_name
                )
                return []
            
            # For numeric columns, calculate range-based chunks
            try:
                min_num = float(min_val)
                max_num = float(max_val)
                range_size = (max_num - min_num) / chunk_workers
                
                chunks = []
                for i in range(chunk_workers):
                    chunk_start = min_num + (i * range_size)
                    chunk_end = min_num + ((i + 1) * range_size) if i < chunk_workers - 1 else max_num
                    chunks.append((chunk_start, chunk_end))
                
                self.logger.info(
                    "Split %s into %d chunks (rows: %d, threshold: %d, workers: %d) using ordering_column '%s'",
                    table_name, len(chunks), row_count, self.large_table_threshold_rows, chunk_workers, ordering_column
                )
                return chunks
            except (TypeError, ValueError):
                # Ordering column is not numeric, can't create value-based chunks
                self.logger.debug(
                    "Ordering column '%s' is not numeric in table %s - cannot create value-based chunks",
                    ordering_column, table_name
                )
                return []
        
        except Exception as e:
            self.logger.warning(
                "Failed to split table %s into chunks: %s. Falling back to sequential processing.",
                table_name, str(e)
            )
            return []
    
    def _validate_chunk(
        self,
        table_name: str,
        chunk_idx: int,
        chunk_start: Optional[Any],
        chunk_end: Optional[Any],
        ordering_column: Optional[str],
        text_columns: List[str],
        pk_columns: List[str],
        column_types_map: Dict[str, str],
        has_primary_key: bool,
        total_rows: int,
        sql_base: str,
        csv_writer_args: Dict[str, Any],
    ) -> Dict[str, Any]:
        """
        Validate a single chunk of a large table.
        
        Processes rows in a chunk (delimited by value ranges from ordering_column),
        collects violations, and STREAMS PK values directly to CSV to avoid memory bloat.
        
        Args:
            table_name: Name of the table being validated
            chunk_idx: 0-based chunk index (for logging)
            chunk_start: Start value of ordering_column range (or None for no range)
            chunk_end: End value of ordering_column range (or None for no range)
            ordering_column: Name of the ordering/range column
            text_columns: List of text columns to validate
            pk_columns: List of primary key columns
            column_types_map: Mapping of column names to their types
            has_primary_key: Whether table has primary keys
            total_rows: Total rows in full table (for progress percentage calculation)
            sql_base: Base SQL query without WHERE/ORDER BY
            csv_writer_args: Arguments to pass to CSVWriter
        
        Returns:
            Dictionary with keys:
            - violations: Dict of {(col_name, char): count} for this chunk (aggregated counts)
            - pk_values: Empty list (PK values written directly to CSV to save memory)
            - rows_processed: Number of rows processed in this chunk
            - violations_count: Total violation count in this chunk
        """
        chunk_violations: Dict[Tuple[str, str], int] = {}
        pk_values_for_this_chunk: List[Tuple] = []  # Temporary buffer for batch writes
        rows_processed = 0
        violations_count = 0
        
        # Get thread identifier for logging
        thread_id = threading.current_thread().ident
        
        try:
            # Build chunk-specific SQL with WHERE clause for value range
            if ordering_column and chunk_start is not None and chunk_end is not None:
                ordering_col_quoted = self.conn.quote_identifier(ordering_column)
                if chunk_idx < self.per_table_chunk_workers - 1:
                    # Not the last chunk, use <= for start
                    where_clause = f"{ordering_col_quoted} >= {chunk_start} AND {ordering_col_quoted} < {chunk_end}"
                else:
                    # Last chunk, use <= for end to include max value
                    where_clause = f"{ordering_col_quoted} >= {chunk_start} AND {ordering_col_quoted} <= {chunk_end}"
                chunk_sql = f"{sql_base} WHERE {where_clause}"
            else:
                chunk_sql = sql_base
            
            self.logger.debug(
                "[Thread-%d] Chunk %d of %s: processing rows with %s",
                thread_id, chunk_idx, table_name, 
                f"{ordering_column} in [{chunk_start}, {chunk_end})" if ordering_column else "full table"
            )
            
            # Fetch rows for this chunk
            try:
                rows_iterator = self.conn.query_batched(chunk_sql, batch_size=self.batch_size, timeout_seconds=self.conn.timeout)
            except Exception as e:
                self.logger.error(
                    "[Thread-%d] Failed to fetch rows for chunk %d of %s: %s",
                    thread_id, chunk_idx, table_name, str(e)
                )
                return {
                    "violations": {},
                    "pk_values": [],
                    "rows_processed": 0,
                    "violations_count": 0
                }
            
            # Process rows in this chunk with progress tracking
            one_percent_threshold = max(1, total_rows // 100)
            last_logged_percentage = 0
            
            for row in rows_iterator:
                rows_processed += 1
                
                if has_primary_key:
                    pk_vals = row[:len(pk_columns)]
                    text_vals = row[len(pk_columns):]
                else:
                    pk_vals = None
                    text_vals = row
                
                row_has_violation = False
                
                for col_name, raw_value in zip(text_columns, text_vals):
                    if raw_value is None or raw_value == "":
                        continue
                    
                    # Decode value (handles CLOBs, encoding, etc.)
                    value = raw_value
                    if hasattr(value, "read") or hasattr(value, "size"):
                        # CLOB handling (simplified - uses default settings)
                        try:
                            value = value.read() if hasattr(value, "read") else str(value)
                        except Exception:
                            continue
                    
                    if isinstance(value, bytes):
                        try:
                            value = value.decode("utf-8")
                        except UnicodeDecodeError:
                            value = value.decode("latin-1", errors="replace")
                    else:
                        value = str(value) if value else ""
                    
                    if not value:
                        continue
                    
                    col_type = column_types_map.get(col_name, "superset")
                    
                    # Check each character
                    for ch in value:
                        is_violation, _ = self._check_char_with_pattern_id(ch, col_type)
                        if not is_violation:
                            continue
                        
                        violations_count += 1
                        row_has_violation = True
                        table_key = (col_name, ch)
                        chunk_violations[table_key] = chunk_violations.get(table_key, 0) + 1
                
                if row_has_violation and has_primary_key and pk_vals is not None:
                    pk_values_for_this_chunk.append(tuple(pk_vals))
                
                # Log progress every 1% of total rows (with thread ID)
                if total_rows >= 100:
                    percentage = (rows_processed * 100) // one_percent_threshold
                    if percentage > last_logged_percentage:
                        last_logged_percentage = percentage
                        percentage_of_table = (rows_processed * 100) // total_rows
                        self.logger.info(
                            "[Thread-%d] Validation %d%% complete for %s (chunk %d: %d of %d rows) [violations: %d]",
                            thread_id, percentage_of_table, table_name, chunk_idx, rows_processed, total_rows, violations_count
                        )
        
        except Exception as e:
            thread_id = threading.current_thread().ident
            self.logger.error(
                "[Thread-%d] Error processing chunk %d of table %s: %s",
                thread_id, chunk_idx, table_name, str(e)
            )
        
        # MEMORY OPTIMIZATION: Write PK values directly to CSV instead of returning them
        # This prevents memory bloat when processing large tables with many violations
        if has_primary_key and pk_values_for_this_chunk:
            try:
                from .writers import CSVWriter
                CSVWriter.write_primary_keys_csv(
                    self.conn.schema,
                    table_name,
                    pk_columns,
                    pk_values_for_this_chunk,
                    self.output_dir,
                    self.run_ts,
                    append_mode=True,  # Append mode: each chunk appends its violations
                )
                thread_id = threading.current_thread().ident
                self.logger.debug(
                    "[Thread-%d] Chunk %d wrote %d PK values to CSV",
                    thread_id, chunk_idx, len(pk_values_for_this_chunk)
                )
            except Exception as e:
                thread_id = threading.current_thread().ident
                self.logger.warning(
                    "[Thread-%d] Failed to write PK values for chunk %d: %s",
                    thread_id, chunk_idx, str(e)
                )
        
        return {
            "violations": chunk_violations,
            "pk_values": [],  # Empty - PK values written directly to CSV
            "rows_processed": rows_processed,
            "violations_count": violations_count
        }
    
    def _process_table(self, table_name: str) -> None:
        """Internal table processing logic.

        Args:
            table_name: Name of the table to validate
        """
        self.logger.debug("Starting process for table: %s", table_name)
        
        # Capture validation start time at the beginning of processing (respects configured timezone)
        validation_start_time = self._get_validation_timestamp()
        
        # Reset per-table metrics to avoid leakage between tables
        self.column_metrics = {}
        try:
            text_columns = self.conn.get_text_columns(table_name)
        except Exception as e:
            error_msg = str(e)
            if "ORA-00942" in error_msg:
                self.logger.warning("Table dropped or inaccessible during processing: %s. Skipping.", table_name)
                return
            elif "ORA-01013" in error_msg:
                self.logger.warning("User cancelled operation for table %s. Skipping.", table_name)
                return
            else:
                raise
        
        # Apply column filtering
        # =================================================================
        # HOT-RELOAD: Use live filtering config (updated via pub/sub events)
        # =================================================================
        # Use _live_filtering_config instead of config.get("filtering") to pick up
        # any hot-reload changes. This ensures column filtering uses current config.
        filtering_config = self._live_filtering_config
        original_count = len(text_columns)
        unfiltered_text_columns = text_columns.copy()  # Keep copy before filtering
        text_columns = FilterService.filter_columns(
            text_columns, filtering_config, self.conn.schema, table_name
        )
        if len(text_columns) < original_count:
            self.logger.info(
                "Filtered columns for %s.%s: %d -> %d (excluded %d)",
                self.conn.schema, table_name, original_count, len(text_columns),
                original_count - len(text_columns)
            )
        
        # Identify excluded columns for later reference
        excluded_columns = set(col.upper() for col in unfiltered_text_columns) - set(col.upper() for col in text_columns)
        if excluded_columns:
            self.logger.debug("Excluded columns for %s: %s", table_name, excluded_columns)
        
        self.logger.debug("Text columns for %s: %s", table_name, text_columns)
        if not text_columns:
            self.logger.info("Skipping table with no text columns: %s", table_name)
            return

        # Build column types map (classification suggestions in dry-run)
        column_types_map = self._build_column_types_map(table_name, text_columns)

        # Dry-run/extraction: sample-based data validation (configurable percentage)
        # Only perform sample validation if column types are configured
        if self.dry_run or self.extraction_mode:
            if self.use_column_types and self.type_pattern_builder is not None:
                column_stats = self._validate_dry_run_samples(table_name, text_columns, column_types_map)
                # Log summary of sample validation results
                for col_name, stats in column_stats.items():
                    passed = stats.get("sample_rows_with_violations", 0) == 0
                    status = "PASSED" if passed else "FAILED"
                    self.logger.info(
                        "Sample validation for %s.%s.%s: %s",
                        self.conn.schema,
                        table_name,
                        col_name,
                        status,
                    )
            else:
                self.logger.debug(
                    "Skipping sample validation for %s.%s (column_types not configured)",
                    self.conn.schema,
                    table_name,
                )
                # Initialize stats for all columns with zeros (no validation performed)
                column_stats = {}
                for col_name in text_columns:
                    column_stats[col_name] = {"sample_rows_scanned": 0, "sample_rows_with_violations": 0}
            
            # Capture validation end time for dry-run metadata (respects configured timezone)
            validation_end_time = self._get_validation_timestamp()
            self._write_minimal_table_metadata(
                table_name, 
                column_types_map, 
                column_stats,
                validation_start_time=validation_start_time,
                validation_end_time=validation_end_time,
                last_validation_timestamp=validation_end_time
            )
            return

        row_count = self.conn.get_row_count(table_name)
        
        # Skip empty tables
        if row_count == 0:
            self.logger.info("Skipping empty table: %s", table_name)
            return
        
        if self.skip_under_rows > 0 and row_count < self.skip_under_rows:
            self.logger.info(
                "Skipping table %s with only %d rows (threshold: %d)",
                table_name,
                row_count,
                self.skip_under_rows,
            )
            return

        # Get primary key columns - check config first, then database
        config_pk = None
        if self.config.get("primary_key_columns"):
            primary_key_columns = self.config["primary_key_columns"]
            # Support nested structure: SCHEMA: { TABLE: [...columns] }
            if isinstance(primary_key_columns.get(self.conn.schema), dict):
                config_pk = primary_key_columns[self.conn.schema].get(table_name)
            else:
                # Support flat structure: SCHEMA.TABLE: [...columns]
                config_key = f"{self.conn.schema}.{table_name}"
                config_pk = primary_key_columns.get(config_key)
        
        pk_columns = self.conn.get_primary_key_columns(table_name, config_pk=config_pk)
        has_primary_key = len(pk_columns) > 0
        self.logger.debug("Primary key columns for %s: %s", table_name, pk_columns)
        
        # Remove primary key columns from text_columns to avoid duplicates
        # This ensures text_columns only contains columns that aren't PKs
        if has_primary_key:
            pk_set = set(col.upper() for col in pk_columns)
            text_columns = [col for col in text_columns if col.upper() not in pk_set]
            self.logger.debug("Text columns after removing PKs for %s: %s", table_name, text_columns)

        # Build column list including primary keys if they exist - use quoted identifiers
        if has_primary_key:
            # Include PK columns first, then text columns
            all_columns = pk_columns + text_columns
            columns_csv = ", ".join(self.conn.quote_identifier(col) for col in all_columns)
        else:
            columns_csv = ", ".join(self.conn.quote_identifier(col) for col in text_columns)
            
        # Use quoted identifiers to prevent SQL injection
        schema_quoted = self.conn.quote_identifier(self.conn.schema)
        table_quoted = self.conn.quote_identifier(table_name)
        qualified_table = f"{schema_quoted}.{table_quoted}"

        # Check if resuming mid-table (for non-dry-run mode)
        resume_row_offset = 0
        is_resume = False
        if not self.dry_run and self.state_manager and self.schema_name:
            resume_row_offset = self.state_manager.get_table_row_offset(self.schema_name, table_name)
            if resume_row_offset > 0:
                is_resume = True
                self.logger.info(
                    "Resuming table %s.%s from row offset %d",
                    self.schema_name, table_name, resume_row_offset
                )

        query_limit = None
        if self.enable_sampling:
            if self.sample_percentage > 0:
                query_limit = int(row_count * self.sample_percentage / 100)
            elif self.sample_size > 0:
                query_limit = self.sample_size
            self.logger.info("Sampling table %s: %d of %d rows", table_name, query_limit or row_count, row_count)

        # Build base SQL query with row ordering
        # Ordering priority:
        # 1. AI-based chronological column detection (if available)
        # 2. Config-specified ordering_column (table-level or global)
        # 3. First matching column from ordering_columns list (table-level or global)
        # 4. Native primary keys
        # 5. Configured primary keys
        # 6. Natural order (ROWID) - fallback with warning
        
        order_by_clause = ""
        ordering_column = None
        
        # Step 1: Try AI detection if classifier is available
        # Note: _ai_classifier is a property of column_classifier, not TableProcessor directly
        ai_classifier = getattr(self.column_classifier, '_ai_classifier', None) if self.column_classifier else None
        if ai_classifier and ai_classifier.enabled:
            try:
                detected_col = ai_classifier.detect_chronological_column(
                    columns=text_columns + pk_columns,
                    context=f"{self.conn.schema}.{table_name}",
                    column_metadata={
                        col: {'data_type': column_types_map.get(col, 'VARCHAR'), 'length': ''}
                        for col in (text_columns + pk_columns)
                    }
                )
                if detected_col:
                    ordering_column = detected_col
                    self.logger.info(
                        "AI detected chronological column '%s' for %s.%s",
                        detected_col, self.conn.schema, table_name
                    )
            except Exception as e:
                self.logger.debug(
                    "AI chronological detection failed for %s.%s: %s. Using config fallback.",
                    self.conn.schema, table_name, str(e)
                )
        
        # Step 2: Get explicit config ordering_column (single column)
        # Supports both ordering_column (singular) and ordering_columns (plural)
        if not ordering_column:
            scheduling = self.config.get("scheduling") or {}
            defaults = scheduling.get("defaults", {})
            # Try singular form first
            ordering_column = defaults.get("ordering_column")
            # If not found and it's a list, use the first item from ordering_columns
            if not ordering_column:
                ordering_columns_list = defaults.get("ordering_columns")
                if isinstance(ordering_columns_list, list) and ordering_columns_list:
                    ordering_column = ordering_columns_list[0]
            # Fall back to old path
            if not ordering_column:
                ordering_column = (scheduling.get("ordering") or {}).get("ordering_column")
        
        # Step 3: Try table-level ordering_column override from schema_scheduling
        if not ordering_column:
            schema_scheduling = self.config.get("schema_scheduling", {})
            if isinstance(schema_scheduling, dict):
                schema_config = schema_scheduling.get(self.conn.schema, {})
                if isinstance(schema_config, dict):
                    # Check schema-level ordering_column first
                    ordering_column = schema_config.get("ordering_column")
                    # Then check table-level override
                    if not ordering_column:
                        table_config = schema_config.get("tables", {}).get(table_name, {})
                        if isinstance(table_config, dict):
                            ordering_column = table_config.get("ordering_column")
        
        # Step 4: Try ordering_columns list (multiple columns to choose from)
        # Supports both ordering_column (singular) and ordering_columns (plural)
        # Only use this fallback if no single column was found in previous steps
        if not ordering_column:
            # Try row_ordering section first (new schema-specific location)
            row_ordering = self.config.get("row_ordering", {})
            schema_ordering = row_ordering.get(self.conn.schema, {})
            ordering_columns = schema_ordering.get("ordering_columns")
            
            # Fall back to old scheduling.defaults path for backward compatibility
            if not ordering_columns:
                scheduling = self.config.get("scheduling") or {}
                defaults = scheduling.get("defaults", {})
                # Try plural form first
                ordering_columns = defaults.get("ordering_columns")
                # If not found, try singular form as list
                if not ordering_columns:
                    ordering_col = defaults.get("ordering_column")
                    if isinstance(ordering_col, list):
                        ordering_columns = ordering_col
                # Fall back to old path
                if not ordering_columns:
                    ordering_columns = ((scheduling.get("ordering") or {}).get("ordering_columns")) or []
            
            # Ensure it's a list for iteration
            if isinstance(ordering_columns, str):
                ordering_columns = [ordering_columns]
            
            if ordering_columns and isinstance(ordering_columns, list):
                available_cols = {col.upper(): col for col in (text_columns + pk_columns)}
                # Use the FIRST matching column from the list (not all of them)
                for col in ordering_columns:
                    if col.upper() in available_cols:
                        ordering_column = available_cols[col.upper()]
                        self.logger.debug(
                            "Using ordering_columns fallback column '%s' (first match from %s) for %s.%s",
                            ordering_column, ordering_columns, self.conn.schema, table_name
                        )
                        break  # Stop at first match
        
        # Check if ordering column is excluded and needs to be added to SELECT
        columns_to_add_for_ordering = []
        if ordering_column and ordering_column.upper() in excluded_columns:
            self.logger.debug(
                "Ordering column '%s' is excluded but needed for sorting in %s.%s",
                ordering_column, self.conn.schema, table_name
            )
            columns_to_add_for_ordering.append(ordering_column)
        
        # Rebuild columns_csv to include excluded ordering column if needed
        if columns_to_add_for_ordering:
            if has_primary_key:
                all_columns = pk_columns + text_columns + columns_to_add_for_ordering
            else:
                all_columns = text_columns + columns_to_add_for_ordering
            columns_csv = ", ".join(self.conn.quote_identifier(col) for col in all_columns)
            self.logger.debug(
                "Added excluded columns to SELECT for sorting: %s",
                columns_to_add_for_ordering
            )
        
        # Build ORDER BY clause based on priority
        if ordering_column:
            # Use detected or configured ordering column (single column)
            try:
                ordering_col_quoted = self.conn.quote_identifier(ordering_column)
                order_by_clause = f"ORDER BY {ordering_col_quoted} ASC"
                detection_source = "AI" if ai_classifier else "config"
                self.logger.info(
                    "Using ordering_column '%s' (%s detected) for chronological row ordering (oldest to newest)",
                    ordering_column, detection_source
                )
            except Exception as e:
                self.logger.warning(
                    "Failed to use ordering_column '%s' for %s: %s. Falling back to PKs.",
                    ordering_column, table_name, str(e)
                )
                ordering_column = None
        
        if not ordering_column and has_primary_key and pk_columns:
            # Use native/configured primary keys
            pk_cols_quoted = [self.conn.quote_identifier(col) for col in pk_columns]
            order_by_clause = "ORDER BY " + ", ".join(f"{col} ASC" for col in pk_cols_quoted)

            # Fix the ordering - should be "COL1 ASC, COL2 ASC" not "COL1, COL2 ASC"
            pk_cols_quoted = [self.conn.quote_identifier(col) for col in pk_columns]
            order_by_clause = "ORDER BY " + ", ".join(f"{col} ASC" for col in pk_cols_quoted)
            self.logger.debug(
                "Using primary key columns %s for chronological row ordering",
                pk_columns
            )
        elif not ordering_column and not has_primary_key:
            # Fall back to natural order with warning
            self.logger.warning(
                "Table %s.%s has no ordering_column, primary keys, or configured PKs. "
                "Using natural row order (may not be chronological).",
                self.conn.schema, table_name
            )
        
        # Build base SQL query
        if self.enable_sampling and 0 < self.sample_percentage < 100:
            base_sql = f"SELECT {columns_csv} FROM {qualified_table} SAMPLE({self.sample_percentage})"
        else:
            base_sql = f"SELECT {columns_csv} FROM {qualified_table}"
        
        # Add ORDER BY to base SQL if we have one
        if order_by_clause:
            base_sql = f"{base_sql} {order_by_clause}"
        
        # If resuming, wrap query with ROW_NUMBER to skip already-processed rows
        if is_resume:
            # For resume with ordering, use ROW_NUMBER() OVER (ORDER BY rowid)
            # This maintains row position across resumed runs
            sql = f"""
            SELECT {columns_csv} FROM (
              SELECT {columns_csv}, ROW_NUMBER() OVER (ORDER BY rowid) as rn 
              FROM ({base_sql})
            ) WHERE rn > {resume_row_offset}
            """
        else:
            sql = base_sql
        
        self.logger.debug("Query for %s (row_count=%d): %s", table_name, row_count, sql[:100])

        # Build column types map for type-based validation (already built above)
        if self.use_column_types:
            self.logger.debug(
                "Column types for %s: %s",
                table_name,
                {k: v for k, v in column_types_map.items() if v != "superset"},
            )

        encoding_warned = False
        violations_found = 0
        table_violations: Dict[Tuple[str, str], int] = {}
        pk_values_with_violations: List[Tuple] = []
        max_violations_reached = False
        
        # ===================================================================
        # LARGE TABLE CHUNKING: Check if table qualifies for parallel processing
        # ===================================================================
        # For tables with:
        #   - row_count > large_table_threshold_rows (default 100K)
        #   - ordering_column for range-based chunk splitting
        # Split into N chunks and process in parallel using ThreadPoolExecutor.
        # Each chunk processes independently, enabling 4-8x speedup for large sorted tables.
        #
        chunks = self._split_table_into_chunks(table_name, row_count, pk_columns, ordering_column)
        use_chunk_processing = bool(chunks) and not is_resume
        
        if use_chunk_processing:
            self.logger.info(
                "Starting parallel chunk processing for %s.%s: %d chunks, %d workers, %d rows",
                self.conn.schema, table_name, len(chunks), self.per_table_chunk_workers, row_count
            )
            
            # Build base SQL without resume offset for chunk processing
            # (each chunk has its own WHERE clause for range)
            chunk_sql_base = base_sql
            
            # Determine safe worker count based on available system resources
            safe_worker_count = self._get_safe_worker_count(table_name, self.per_table_chunk_workers)
            
            try:
                # Process chunks in parallel
                all_violations: Dict[Tuple[str, str], int] = {}
                # NOTE: PK values no longer accumulated here - chunks write directly to CSV
                total_violations_found = 0
                
                with ThreadPoolExecutor(max_workers=safe_worker_count) as executor:
                    # Submit all chunk validation tasks
                    futures = {}
                    for chunk_idx, (chunk_start, chunk_end) in enumerate(chunks):
                        future = executor.submit(
                            self._validate_chunk,
                            table_name,
                            chunk_idx,
                            chunk_start,
                            chunk_end,
                            ordering_column,
                            text_columns,
                            pk_columns,
                            column_types_map,
                            has_primary_key,
                            row_count,
                            chunk_sql_base,
                            {},  # csv_writer_args not needed yet
                        )
                        futures[future] = chunk_idx
                    
                    # Collect results as chunks complete
                    for future in as_completed(futures):
                        chunk_idx = futures[future]
                        try:
                            result = future.result()
                            # Aggregate violations from chunk
                            for (col_name, ch), count in result["violations"].items():
                                table_key = (col_name, ch)
                                all_violations[table_key] = all_violations.get(table_key, 0) + count
                            
                            # Note: PK values handled directly in _validate_chunk (no accumulation here)
                            total_violations_found += result["violations_count"]
                            
                            # Thread-safe logging with thread identifier
                            thread_id = threading.current_thread().ident
                            self.logger.debug(
                                "[Thread-%d] Chunk %d of %s completed: %d violations, %d rows processed",
                                thread_id, chunk_idx, table_name, result["violations_count"], result["rows_processed"]
                            )
                        except Exception as e:
                            thread_id = threading.current_thread().ident
                            self.logger.error(
                                "[Thread-%d] Chunk %d of table %s failed: %s",
                                thread_id, chunk_idx, table_name, str(e)
                            )
                            raise
                
                # Use aggregated violations from chunks
                # NOTE: PK values are written directly to CSV by each chunk (streaming mode)
                # so we don't accumulate them in memory here
                table_violations = all_violations
                pk_values_with_violations = []  # Already written to CSV by chunks
                violations_found = total_violations_found
                
                self.logger.info(
                    "Parallel chunk processing completed for %s.%s: %d total violations found (used %d workers, PK values streamed to CSV)",
                    self.conn.schema, table_name, violations_found, safe_worker_count
                )
            
            except Exception as e:
                self.logger.error(
                    "Chunk processing failed for %s.%s: %s. Falling back to sequential processing.",
                    self.conn.schema, table_name, str(e)
                )
                use_chunk_processing = False

        # If not using chunk processing (or chunk processing failed), use sequential row-by-row
        if not use_chunk_processing:
            
            # Get CLOB settings from performance_tuning config (with fallback for backwards compatibility)
            perf_tuning = self.config.get("performance_tuning", {})
            if isinstance(perf_tuning, dict):
                max_clob_size_mb = perf_tuning.get("max_clob_size_mb", 10.0)
                clob_chunk_size_kb = perf_tuning.get("clob_chunk_size_kb", 64)
            else:
                # Pydantic model format
                max_clob_size_mb = perf_tuning.max_clob_size_mb if hasattr(perf_tuning, 'max_clob_size_mb') else 10.0
                clob_chunk_size_kb = perf_tuning.clob_chunk_size_kb if hasattr(perf_tuning, 'clob_chunk_size_kb') else 64

            # Calculate query timeout based on row count
            try:
                timeout_manager = get_table_timeout_manager()
                query_timeout_seconds = timeout_manager.calculator.calculate_timeout(row_count)
                self.logger.debug(
                    "Calculated query timeout for %s.%s: %d seconds (based on %d rows)",
                    self.conn.schema, table_name, query_timeout_seconds, row_count
                )
            except Exception as e:
                # Fallback to connection default if timeout manager not available
                query_timeout_seconds = self.conn.timeout
                self.logger.debug(
                    "Failed to calculate adaptive timeout for %s.%s: %s, using default: %d seconds",
                    self.conn.schema, table_name, str(e), query_timeout_seconds
                )

            try:
                rows_iterator = self.conn.query_batched(sql, batch_size=self.batch_size, limit=query_limit, timeout_seconds=query_timeout_seconds)
            except Exception as e:
                error_msg = str(e)
                if "ORA-00942" in error_msg:
                    self.logger.warning("Table %s was dropped or became inaccessible. Skipping.", table_name)
                    return
                elif "ORA-01013" in error_msg:
                    self.logger.warning("Operation cancelled for table %s. Skipping.", table_name)
                    return
                else:
                    raise

            def decode_value(raw_value: Any, col_name: str) -> Optional[str]:
                """Decode raw DB values, handling CLOBs and encoding fallbacks."""
                nonlocal encoding_warned

                value = raw_value
                if hasattr(value, "read") or hasattr(value, "size"):
                    value = self._read_clob_value(value, max_clob_size_mb, clob_chunk_size_kb)
                    if value is None:
                        return None

                if isinstance(value, bytes):
                    try:
                        return value.decode("utf-8")
                    except UnicodeDecodeError:
                        if not encoding_warned:
                            self.logger.warning("Encoding fallback applied for %s.%s", table_name, col_name)
                            encoding_warned = True
                        return value.decode("latin-1", errors="replace")

                return str(value)

            iterable = rows_iterator
            if self.show_progress:
                # Load display config (with fallback for backwards compatibility)
                display_config = self.config.get("display", {})
                if isinstance(display_config, dict):
                    mininterval = display_config.get("tqdm_mininterval", 0.1)
                    smoothing = display_config.get("tqdm_smoothing", 0.1)
                else:
                    # Pydantic model format
                    mininterval = display_config.tqdm_mininterval if hasattr(display_config, 'tqdm_mininterval') else 0.1
                    smoothing = display_config.tqdm_smoothing if hasattr(display_config, 'tqdm_smoothing') else 0.1
                
                iterable = tqdm(
                    rows_iterator,
                    total=query_limit or row_count,
                    desc=f"Checking {table_name}",
                    unit="rows",
                    leave=True,
                    dynamic_ncols=True,
                    mininterval=mininterval,
                    smoothing=smoothing,
                    file=sys.stderr,
                    bar_format="{desc}: {percentage:3.0f}%|{bar}| {n_fmt}/{total_fmt} [{elapsed}<{remaining}, {rate_fmt}]",
                )

            try:
                current_row_offset = resume_row_offset
                rows_in_batch = 0
                
                # Use instance variables for performance settings (updated by performance change events)
                # These may be hot-reloaded during table processing
                state_update_freq = self.state_update_frequency
                
                batch_update_frequency = max(state_update_freq, self.batch_size)  # Update state based on configured frequency or batch size
                
                # =================================================================
                # HOT-RELOAD: Track row count for abort check frequency
                # =================================================================
                rows_since_abort_check = 0
                
                for row in iterable:
                    # =============================================================
                    # HOT-RELOAD ABORT CHECK
                    # =============================================================
                    # Check every N rows if table was excluded via config hot-reload.
                    # N is configurable via performance_tuning.abort_check_frequency (default: 500)
                    # This allows graceful abort when user adds table to exclude_tables mid-run.
                    rows_since_abort_check += 1
                    if rows_since_abort_check >= self._abort_check_frequency:
                        rows_since_abort_check = 0
                        self.logger.debug("[HOTRELOAD] Checking abort status at row %d for table %s", current_row_offset, table_name)
                        if self._should_abort_for_hotreload(table_name):
                            self.logger.warning(
                                "Aborting %s.%s processing - excluded during hot-reload (after %d rows). "
                                "Automatic cleanup will remove all partial results from disk and state database.",
                                self.conn.schema, table_name, current_row_offset
                            )
                            # Update state manager with partial progress before aborting
                            if self.state_manager and self.schema_name:
                                self.state_manager.update_table_progress(
                                    self.schema_name, table_name, current_row_offset
                                )
                            # Clean up partial CSV artifacts, metadata, and state database
                            # This is automatic to ensure excluded tables don't show in dashboard
                            if self.on_abort_cleanup:
                                try:
                                    self.on_abort_cleanup()
                                    self.logger.info(
                                        "Automatic cleanup completed for %s.%s - results removed from disk and state database. "
                                        "Dashboard will not show this table.",
                                        self.conn.schema, table_name
                                    )
                                except Exception as e:
                                    self.logger.warning(
                                        "Failed to clean up artifacts for %s.%s: %s. "
                                        "Manual cleanup may be needed with cleanup_excluded_results.py",
                                        self.conn.schema, table_name, str(e)
                                    )
                            break
                    
                    if self.max_violations > 0 and violations_found >= self.max_violations:
                        message = f"Reached max violations ({self.max_violations}) for table {table_name}, stopping scan"
                        if self.show_progress:
                            tqdm.write(message, file=sys.stderr)
                        else:
                            self.logger.info(message)
                        max_violations_reached = True
                        break

                    # Track current row position
                    current_row_offset += 1
                    rows_in_batch += 1

                    if has_primary_key:
                        pk_vals = row[:len(pk_columns)]
                        text_vals = row[len(pk_columns):]
                    else:
                        pk_vals = None
                        text_vals = row

                    if len(text_vals) != len(text_columns):
                        self.logger.warning(
                            "Column count mismatch in table %s: expected %d text columns, got %d values. Skipping row.",
                            table_name, len(text_columns), len(text_vals)
                        )
                        continue

                    row_has_violation = False

                    for col_name, raw_value in zip(text_columns, text_vals):
                        if raw_value is None or raw_value == "":
                            continue

                        if col_name not in self.column_metrics:
                            self.column_metrics[col_name] = {
                                "start_time": time.time(),
                                "rows_scanned": 0,
                                "violations": 0,
                                "column_type": column_types_map.get(col_name, "superset"),
                            }

                        col_metric = self.column_metrics[col_name]
                        col_metric["rows_scanned"] += 1

                        value = decode_value(raw_value, col_name)
                        if value is None:
                            continue

                        col_type = column_types_map.get(col_name, "superset")

                        for idx, ch in enumerate(value):
                            # Use new method that returns both is_violation and pattern_id
                            is_violation, pattern_id = self._check_char_with_pattern_id(ch, col_type)
                            if not is_violation:
                                continue

                            violations_found += 1
                            row_has_violation = True
                            col_metric["violations"] += 1
                            table_key = (col_name, ch)
                            table_violations[table_key] = table_violations.get(table_key, 0) + 1
                            
                            # Track pattern_id for this violation (for CSV output)
                            # Initialize pattern_ids_map if not exists
                            if not hasattr(self, 'pattern_ids_map'):
                                self.pattern_ids_map: Dict[Tuple[str, str], str] = {}
                            # Store pattern_id (pattern_id is None for violations since char doesn't match any pattern)
                            if (col_name, ch) not in self.pattern_ids_map:
                                self.pattern_ids_map[(col_name, ch)] = pattern_id or col_type

                            if self.dry_run:
                                with self.lock:
                                    col_key = (self.conn.schema, table_name, col_name)
                                    if self.sample_counts[col_key] < self.sample_limit and len(self.sample_rows) < self.max_sample_rows_global:
                                        snippet_start = max(0, idx - self.snippet_length)
                                        snippet_end = idx + self.snippet_length + 1
                                        snippet = value[snippet_start:snippet_end]
                                        redacted_snippet = self._redact_snippet(snippet)
                                        self.sample_rows.append(
                                            {
                                                "schema": self.conn.schema,
                                                "table": table_name,
                                                "column": col_name,
                                                "column_type": col_type,
                                                "char": ch,
                                                "codepoint": f"U+{ord(ch):04X}",
                                                "snippet": redacted_snippet,
                                            }
                                        )
                                        self.sample_counts[col_key] += 1

                            if self.max_violations > 0 and violations_found >= self.max_violations:
                                max_violations_reached = True
                                break

                        if max_violations_reached:
                            break

                    if row_has_violation and has_primary_key and pk_vals is not None:
                        pk_values_with_violations.append(tuple(pk_vals))

                    if max_violations_reached:
                        break
                    
                    # Check for table exclusion every state_update_frequency rows
                    if not self.dry_run and rows_in_batch >= batch_update_frequency:
                        # Check if this table has been excluded
                        if self.check_exclusion_flag():
                            self.logger.info(
                                "Table %s.%s excluded from validation, stopping processing at row %d",
                                self.schema_name, table_name, current_row_offset
                            )
                            # Save current state as partial
                            if self.state_manager and self.schema_name:
                                self.state_manager.update_table_row_progress(
                                    self.schema_name, table_name, current_row_offset, violations_found,
                                    stop_reason="EXCLUDED", is_partial=True
                                )
                            # Revert global violations for this table to prevent dirty data in summary
                            schema_table = f"{self.schema_name}.{table_name}"
                            with self.lock:
                                if schema_table in self.global_violations:
                                    del self.global_violations[schema_table]
                            # Break out of row loop to stop processing
                            break
                        
                        # Update state with normal progress
                        if self.state_manager and self.schema_name:
                            self.state_manager.update_table_row_progress(
                                self.schema_name, table_name, current_row_offset, violations_found
                            )
                        rows_in_batch = 0
            finally:
                if self.show_progress and hasattr(iterable, "close"):
                    try:
                        iterable.close()
                    except Exception:
                        pass

        if table_violations:
            # Check if we have pattern_ids to pass (from multi-pattern validation)
            pattern_ids_to_write = getattr(self, 'pattern_ids_map', None) if hasattr(self, 'pattern_ids_map') else None
            
            CSVWriter.write_table_csv(
                self.conn.schema,
                table_name,
                table_violations,
                row_count,
                self.output_dir,
                self.run_ts,
                column_types_map if self.use_column_types else None,
                pattern_ids_map=pattern_ids_to_write,
                append_mode=is_resume,
            )
            self.logger.info(
                "Wrote CSV for table %s.%s with %d violation types",
                self.conn.schema,
                table_name,
                len(table_violations),
            )
            
            # Track global violations for summary report
            schema_table = f"{self.conn.schema}.{table_name}"
            with self.lock:
                for (column, char), count in table_violations.items():
                    if char not in self.global_violations:
                        self.global_violations[char] = {}
                    if schema_table not in self.global_violations[char]:
                        self.global_violations[char][schema_table] = 0
                    self.global_violations[char][schema_table] += count
            
            # Write primary keys CSV if we have PK info
            # NOTE: For chunk processing, PK values already written to CSV by chunks in streaming mode
            # Only write here for sequential (non-chunk) processing
            if has_primary_key and pk_values_with_violations and not use_chunk_processing:
                CSVWriter.write_primary_keys_csv(
                    self.conn.schema,
                    table_name,
                    pk_columns,
                    pk_values_with_violations,
                    self.output_dir,
                    self.run_ts,
                    append_mode=is_resume,
                )
                self.logger.info(
                    "Wrote primary keys CSV for table %s.%s with %d unique rows",
                    self.conn.schema,
                    table_name,
                    len(set(pk_values_with_violations)),
                )
            
            # Write sample rows for this table (if dry_run enabled and samples collected)
            if self.dry_run:
                # Filter and clear samples under lock for thread safety
                with self.lock:
                    table_samples = [s for s in self.sample_rows if s["table"] == table_name]
                    # Remove samples we're about to write to keep memory bounded
                    if table_samples:
                        self.sample_rows = [s for s in self.sample_rows if s["table"] != table_name]
                
                # Write outside lock (I/O bound operation)
                if table_samples:
                    CSVWriter.write_sample_rows(
                        table_samples,
                        self.output_dir,
                        self.conn.schema,
                        table_name,
                    )
                    self.logger.info(
                        "Wrote %d sample rows for table %s.%s",
                        len(table_samples),
                        self.conn.schema,
                        table_name,
                    )
            
            # Finalize column metrics timing
            for col_name, col_metric in self.column_metrics.items():
                col_metric["validation_time_sec"] = time.time() - col_metric["start_time"]
                del col_metric["start_time"]  # Clean up temporary field
            
            # Write column performance metrics CSV
            self._write_column_metrics(table_name, row_count)
            
            # Capture validation end time for metadata (respects configured timezone)
            validation_end_time = self._get_validation_timestamp()
            
            # Write metadata YAML file for this table (only if violations found)
            self._write_table_metadata(
                table_name, 
                text_columns, 
                row_count, 
                column_types_map, 
                validation_start_time=validation_start_time,
                validation_end_time=validation_end_time,
                last_validation_timestamp=validation_end_time
            )
        
        # Always write per-table YAML metadata (for all tables, with or without violations)
        # This ensures classification data is persisted for future runs
        # Capture validation end time for metadata (respects configured timezone)
        validation_end_time = self._get_validation_timestamp()
        self._write_minimal_table_metadata(
            table_name, 
            column_types_map,
            validation_start_time=validation_start_time,
            validation_end_time=validation_end_time,
            last_validation_timestamp=validation_end_time
        )
        
        # Mark table as fully processed in state (for non-dry-run mode)
        if not self.dry_run and self.state_manager and self.schema_name:
            self.state_manager.mark_table_complete(self.database_alias, self.schema_name, table_name, current_row_offset)
            self.logger.debug("Marked table %s.%s.%s complete after %d rows", self.database_alias, self.schema_name, table_name, current_row_offset)
    
    def _read_clob_value(self, clob_value: Any, max_size_mb: float = 10.0, chunk_size_kb: int = 64) -> Optional[str]:
        """Read CLOB with chunked streaming and size limits.
        
        Uses chunked reading to avoid loading entire CLOB into memory at once.
        This is memory-efficient for large CLOBs that are still under the size limit.
        
        Args:
            clob_value: CLOB object or value from Oracle database
            max_size_mb: Maximum size in MB to process (default 10)
            chunk_size_kb: Chunk size in KB for streaming reads (default 64)
        
        Returns:
            String content or None if size limit exceeded or read failed
            
        Note:
            CLOBs exceeding max_size_mb are skipped entirely.
            Chunked reading reduces peak memory usage for valid CLOBs.
        """
        try:
            if clob_value is None:
                return None
            
            max_bytes = int(max_size_mb * 1024 * 1024)
            chunk_bytes = chunk_size_kb * 1024
            
            # Check size before reading (if size method available)
            if hasattr(clob_value, 'size'):
                try:
                    clob_length = clob_value.size()
                    if clob_length > max_bytes:
                        self.logger.debug(
                            "CLOB exceeds size limit (%.1f MB): %d bytes. Skipping.",
                            max_size_mb, clob_length
                        )
                        return None
                except Exception:
                    # size() failed, continue with chunked read
                    pass
            elif hasattr(clob_value, '__len__'):
                clob_length = len(clob_value)
                if clob_length > max_bytes:
                    self.logger.debug(
                        "CLOB exceeds size limit (%.1f MB): %d bytes. Skipping.",
                        max_size_mb, clob_length
                    )
                    return None
            
            # Chunked streaming read for CLOB objects
            if hasattr(clob_value, 'read'):
                chunks = []
                total_read = 0
                iterations = 0
                
                while iterations < self.max_clob_read_iterations:
                    iterations += 1
                    # Read in chunks to manage memory
                    chunk = clob_value.read(chunk_bytes)
                    if not chunk:
                        break
                    
                    total_read += len(chunk) if isinstance(chunk, (str, bytes)) else len(str(chunk))
                    
                    # Check if we've exceeded the limit mid-read
                    if total_read > max_bytes:
                        self.logger.debug(
                            "CLOB exceeded size limit during read (%.1f MB): %d bytes read. Skipping.",
                            max_size_mb, total_read
                        )
                        return None
                    
                    chunks.append(chunk)
                
                if iterations >= self.max_clob_read_iterations:
                    self.logger.warning(
                        "CLOB read exceeded max iterations (%d). Possible streaming issue.",
                        self.max_clob_read_iterations
                    )
                    return None
                
                # Join all chunks
                if chunks:
                    if isinstance(chunks[0], bytes):
                        return b''.join(chunks).decode('utf-8', errors='replace')
                    return ''.join(chunks)
                return ''
            else:
                # Not a CLOB object, convert to string
                result = str(clob_value)
                if len(result) > max_bytes:
                    self.logger.debug(
                        "Value exceeds size limit (%.1f MB): %d bytes. Skipping.",
                        max_size_mb, len(result)
                    )
                    return None
                return result
                
        except Exception as e:
            self.logger.warning("Failed to read CLOB: %s", e)
            return None
    def _on_performance_changed(self, event: PerformanceChangeEvent) -> None:
        """Handle performance setting change event notification.
        
        Updates safe performance settings dynamically without restart.
        Logs warnings for excessive changes to the same setting.
        
        Args:
            event: PerformanceChangeEvent with setting_name, old_value, new_value, timestamp
        """
        setting_name = event.setting_name
        new_value = event.new_value
        
        with self._perf_lock:
            # Track how many times this setting has changed
            if setting_name not in self._perf_change_count:
                self._perf_change_count[setting_name] = 0
            self._perf_change_count[setting_name] += 1
            change_count = self._perf_change_count[setting_name]
            
            # Handle safe performance settings (all updates under lock)
            if setting_name == 'max_clob_read_size_mb':
                self.max_clob_read_size_mb = new_value
                self.logger.info(
                    "Updated max_clob_read_size_mb to %s (change #%d)",
                    new_value, change_count
                )
            elif setting_name == 'state_update_frequency':
                self.state_update_frequency = new_value
                self.logger.info(
                    "Updated state_update_frequency to %s (change #%d)",
                    new_value, change_count
                )
            elif setting_name == 'clob_chunk_size_kb':
                self.clob_chunk_size_kb = new_value
                self.logger.info(
                    "Updated clob_chunk_size_kb to %s (change #%d)",
                    new_value, change_count
                )
            else:
                # Unknown safe setting - log as debug
                self.logger.debug(
                    "Performance setting %s changed to %s (unhandled type)",
                    setting_name, new_value
                )
            
            # Warn if the same setting is changed too frequently (>3 times in a run)
            if change_count > 3:
                self.logger.warning(
                    "Performance setting %s has been changed %d times in this run. "
                    "This may indicate configuration instability.",
                    setting_name, change_count
                )

    # =========================================================================
    # HOT-RELOAD EVENT CALLBACKS
    # =========================================================================
    
    def _on_filtering_reload(self, event: FilteringReloadEvent) -> None:
        """Handle filtering reload event from pub/sub.
        
        Updates live filtering config reference with new exclusions and column filters.
        Only applies event if it's for this worker's schema (or applies to all schemas).
        All subsequent column filtering and abort checks will use new config.
        
        Args:
            event: FilteringReloadEvent with new exclude/include patterns, column filters, and optional schema
        
        Thread Safety:
            Dict assignment is atomic (GIL-protected). Worker continues with
            last-known-good config if callback fails.
        """
        try:
            # Check if event applies to this worker's schema
            # If event.schema is None, it applies to all schemas (flat format)
            # If event.schema is specified, only apply if it matches this worker's schema
            if event.schema is not None and event.schema != self.schema_name:
                # Event is for a different schema, skip it
                return
            
            # Get current schema key (preserve existing structure if possible)
            schema_key = self.schema_name if self.schema_name else 'VBMSUI'
            
            # Create new filtering config dict atomically
            # Support both nested format (with schema keys) and flat format
            exclude_tables_list = list(event.exclude_tables)
            include_tables_list = list(event.include_tables)
            
            self._live_filtering_config = {
                schema_key: {
                    'exclude_tables': exclude_tables_list,
                    'include_tables': include_tables_list,
                    'include_columns': event.include_columns,  # Hot-reload for column filtering
                    'exclude_columns': event.exclude_columns   # Hot-reload for column filtering
                }
            }
            
            self.logger.debug(
                "Filtering config updated via hot-reload: %d exclude, %d include patterns, "
                "%d include_columns tables, %d exclude_columns tables (schema=%s)",
                len(exclude_tables_list),
                len(include_tables_list),
                len(event.include_columns),
                len(event.exclude_columns),
                schema_key
            )
            
            # Log all exclude patterns for debugging (not just first 3)
            if exclude_tables_list:
                self.logger.debug(
                    "Updated exclude patterns: %s",
                    exclude_tables_list
                )
            
            # Log column filtering updates
            if event.include_columns:
                self.logger.debug(
                    "Updated include_columns for tables: %s",
                    list(event.include_columns.keys())
                )
            if event.exclude_columns:
                self.logger.debug(
                    "Updated exclude_columns for tables: %s",
                    list(event.exclude_columns.keys())
                )
            
            # Check if this table is now excluded
            self._check_if_table_excluded_by_hotreload()
            
        except Exception as e:
            # Callback failure - worker continues with last-known-good config
            self.logger.error(
                "Exception in filtering reload callback: %s (continuing with last config)",
                str(e),
                exc_info=True
            )
    
    def _on_column_types_reload(self, event: ColumnTypesReloadEvent) -> None:
        """Handle column types reload event from pub/sub.
        
        Updates type_pattern_builder reference for column type classification.
        
        Args:
            event: ColumnTypesReloadEvent with new TypePatternBuilder
        
        Thread Safety:
            Reference assignment is atomic. Worker continues with
            last-known-good patterns if callback fails.
        """
        try:
            if event.type_pattern_builder:
                self.type_pattern_builder = event.type_pattern_builder
                self.logger.debug("Type pattern builder updated via hot-reload")
        except Exception as e:
            # Callback failure - worker continues with last-known-good patterns
            self.logger.error(
                "Exception in column types reload callback: %s (continuing with last patterns)",
                str(e)
            )
    
    def _on_performance_reload(self, event: PerformanceReloadEvent) -> None:
        """Handle performance reload event from pub/sub.
        
        Updates abort_check_frequency (affects how often we check if table excluded).
        Workers can dynamically adjust responsiveness without restarting.
        
        Args:
            event: PerformanceReloadEvent with new performance settings
        
        Thread Safety:
            Integer assignment is atomic. Worker continues with
            last frequency if callback fails.
        """
        try:
            self._abort_check_frequency = event.abort_check_frequency
            self.logger.debug(
                "Abort check frequency updated via hot-reload: %d rows",
                event.abort_check_frequency
            )
        except Exception as e:
            # Callback failure - worker continues with last frequency
            self.logger.error(
                "Exception in performance reload callback: %s (continuing with last frequency)",
                str(e)
            )
    
    def _check_if_table_excluded_by_hotreload(self) -> bool:
        """Check if this table is now excluded via hot-reload config change.
        
        Uses fnmatch pattern matching against current filtering config.
        
        Returns:
            True if table matches any exclude pattern, False otherwise
        
        Note:
            Called after filtering config is updated via pub/sub event.
            Sets _table_excluded_by_hotreload flag if excluded.
        """
        if not self.schema_name or not self.conn:
            return False
        
        try:
            # Get current table name from connection
            # Note: We don't have direct access to table_name here, so we rely on
            # the flag being checked in the validation loop where we have the table name
            schema_config = self._live_filtering_config.get(self.schema_name, 
                           self._live_filtering_config.get('VBMSUI', {}))
            exclude_patterns = schema_config.get('exclude_tables', [])
            
            # The actual check will happen in _should_abort_for_hotreload
            # where we have access to the table name
            return False
        except Exception as e:
            self.logger.debug("Error checking hotreload exclusion: %s", str(e))
            return False
    
    def _should_abort_for_hotreload(self, table_name: str) -> bool:
        """Check if processing should abort due to hot-reload exclusion or removal from include list.
        
        Uses fnmatch pattern matching to check if table:
        1. Matches any exclude pattern in the current config, OR
        2. Is no longer in the include_tables list (removed from validation scope)
        
        Args:
            table_name: Name of the table being processed
        
        Returns:
            True if table should abort (now excluded or removed from include list), False otherwise
        """
        if self._table_excluded_by_hotreload:
            return True
        
        try:
            # Get schema-specific or default filtering config
            # Handle both dict formats: {schema: {exclude_tables: [...]}} and {exclude_tables: [...]}
            if self.schema_name in self._live_filtering_config:
                schema_config = self._live_filtering_config[self.schema_name]
            elif 'VBMSUI' in self._live_filtering_config:
                schema_config = self._live_filtering_config['VBMSUI']
            else:
                # Fallback: assume _live_filtering_config IS the schema config (flat format)
                schema_config = self._live_filtering_config
            
            exclude_patterns = schema_config.get('exclude_tables', []) if isinstance(schema_config, dict) else []
            include_patterns = schema_config.get('include_tables', ['*']) if isinstance(schema_config, dict) else ['*']
            
            # Build full table identifier
            full_table_name = f"{self.schema_name}.{table_name}" if self.schema_name else table_name
            
            # Debug logging first time (avoid spam)
            if not hasattr(self, '_hotreload_debug_logged'):
                exclude_list = list(exclude_patterns) if exclude_patterns else []
                include_list = list(include_patterns) if include_patterns else []
                self.logger.info(
                    "[HOTRELOAD DEBUG] Abort check for table %s: exclude_count=%d, include_count=%d, config_keys=%s",
                    table_name, len(exclude_list), len(include_list), 
                    list(self._live_filtering_config.keys()) if isinstance(self._live_filtering_config, dict) else "N/A"
                )
                self._hotreload_debug_logged = True
            
            # Check 1: Is table explicitly excluded?
            for pattern in exclude_patterns:
                # Check both with and without schema prefix
                if fnmatch(table_name.upper(), pattern.upper()):
                    self._table_excluded_by_hotreload = True
                    self.logger.warning(
                        "[HOTRELOAD ABORT] Table %s matches exclude pattern '%s' - aborting due to hot-reload",
                        table_name, pattern
                    )
                    return True
                if fnmatch(full_table_name.upper(), pattern.upper()):
                    self._table_excluded_by_hotreload = True
                    self.logger.warning(
                        "[HOTRELOAD ABORT] Table %s matches exclude pattern '%s' - aborting due to hot-reload",
                        full_table_name, pattern
                    )
                    return True
            
            # Check 2: Is table no longer in include_tables?
            # If include_tables has "*" or is empty, all tables are included by default
            # Otherwise, table must match at least one include pattern
            if include_patterns and '*' not in include_patterns:
                table_included = False
                for pattern in include_patterns:
                    if fnmatch(table_name.upper(), pattern.upper()):
                        table_included = True
                        break
                    if fnmatch(full_table_name.upper(), pattern.upper()):
                        table_included = True
                        break
                
                if not table_included:
                    self._table_excluded_by_hotreload = True
                    self.logger.warning(
                        "[HOTRELOAD ABORT] Table %s removed from include_tables - aborting due to hot-reload",
                        table_name
                    )
                    return True
            
            return False
        except Exception as e:
            self.logger.debug("Error in hotreload abort check: %s", str(e))
            return False

    def _on_exclusion_received(self, event: Any) -> None:
        """Handle table exclusion event notification.
        
        Called when this table is excluded from validation mid-run.
        
        Args:
            event: ExclusionEvent with schema, table_name, reason, timestamp
        """
        if event.schema == self.schema_name or event.schema == "GLOBAL":
            self.logger.info(
                "Exclusion event received for %s.%s: %s",
                event.schema,
                event.table_name,
                event.reason
            )

    def check_exclusion_flag(self) -> bool:
        """Check if this table has been excluded from validation.
        
        Returns:
            True if exclusion event was received, False otherwise
        """
        if self.exclusion_subscriber and self.exclusion_subscriber.check_exclusion_received():
            self.logger.warning(
                "Table excluded from validation mid-run: %s",
                self.config_snapshot.get("table_name", "UNKNOWN")
            )
            return True
        return False